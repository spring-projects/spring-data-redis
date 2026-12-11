/*
 * Copyright 2011-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.springframework.data.redis.core;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.RawTargetAccess;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.transaction.support.ResourceHolderSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.Assert;
import org.springframework.util.ReflectionUtils;

/**
 * Helper class that provides static methods for obtaining {@link RedisConnection} from a
 * {@link RedisConnectionFactory}. Includes special support for Spring-managed transactional RedisConnections, e.g.
 * managed by {@link org.springframework.transaction.support.AbstractPlatformTransactionManager}..
 * <p>
 * Used internally by Spring's {@link RedisTemplate}. Can also be used directly in application code.
 *
 * @author Costin Leau
 * @author Christoph Strobl
 * @author Thomas Darimont
 * @author Mark Paluch
 * @author Moritz Halbritter
 * @see #getConnection
 * @see #releaseConnection
 * @see org.springframework.transaction.support.TransactionSynchronizationManager
 */
public abstract class RedisConnectionUtils {

	private static final Log log = LogFactory.getLog(RedisConnectionUtils.class);

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory} and binds the connection to the
	 * current thread to be used in closure-scope, if none is already bound. Considers ongoing transactions by reusing the
	 * transaction-bound connection and allows reentrant connection retrieval. Does not bind the connection to potentially
	 * ongoing transactions.
	 *
	 * @param factory connection factory
	 * @return a new Redis connection without transaction support.
	 */
	public static RedisConnection bindConnection(RedisConnectionFactory factory) {
		return bindConnection(factory, TransactionSupport.SUPPORTS);
	}

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory} and binds the connection to the
	 * current thread to be used in closure-scope, if none is already bound. Considers ongoing transactions by reusing the
	 * transaction-bound connection and allows reentrant connection retrieval. Binds also the connection to the ongoing
	 * transaction if no connection is already bound if {@code transactionSupport} is enabled.
	 *
	 * @param factory connection factory.
	 * @param transactionSupport whether transaction support is enabled.
	 * @return a new Redis connection with transaction support if requested.
	 * @deprecated since 4.3, for removal. Use {@link #bindConnection(RedisConnectionFactory, TransactionSupport)}
	 *             instead.
	 */
	@Deprecated(since = "4.3", forRemoval = true)
	public static RedisConnection bindConnection(RedisConnectionFactory factory, boolean transactionSupport) {
		return bindConnection(factory, toTransactionSupport(transactionSupport));
	}

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory} and bind the connection to the
	 * current thread to be used in closure-scope, if none is already bound. Allows reentrant connection retrieval. See
	 * {@link #doGetConnection(RedisConnectionFactory, boolean, boolean, TransactionSupport)} for how
	 * {@code transactionSupport} affects reusing and binding connections.
	 *
	 * @param factory connection factory.
	 * @param transactionSupport the transaction support mode.
	 * @return the bound Redis connection.
	 * @since 4.3
	 */
	public static RedisConnection bindConnection(RedisConnectionFactory factory,
			TransactionSupport transactionSupport) {
		return doGetConnection(factory, true, true, transactionSupport);
	}

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory}. Is aware of existing connections
	 * bound to the current transaction (when using a transaction manager) or the current thread (when binding a
	 * connection to a closure-scope). Does not bind newly created connections to ongoing transactions.
	 *
	 * @param factory connection factory for creating the connection.
	 * @return an active Redis connection without transaction management.
	 */
	public static RedisConnection getConnection(RedisConnectionFactory factory) {
		return getConnection(factory, TransactionSupport.SUPPORTS);
	}

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory}. Is aware of existing connections
	 * bound to the current transaction (when using a transaction manager) or the current thread (when binding a
	 * connection to a closure-scope).
	 *
	 * @param factory connection factory for creating the connection.
	 * @param transactionSupport whether transaction support is enabled.
	 * @return an active Redis connection with transaction management if requested.
	 * @deprecated since 4.3, for removal. Use {@link #getConnection(RedisConnectionFactory, TransactionSupport)}
	 *             instead.
	 */
	@Deprecated(since = "4.3", forRemoval = true)
	public static RedisConnection getConnection(RedisConnectionFactory factory, boolean transactionSupport) {
		return getConnection(factory, toTransactionSupport(transactionSupport));
	}

	/**
	 * Obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory}. Is aware of existing connections
	 * bound to the current transaction (when using a transaction manager) or the current thread (when binding a
	 * connection to a closure-scope). See
	 * {@link #doGetConnection(RedisConnectionFactory, boolean, boolean, TransactionSupport)} for how
	 * {@code transactionSupport} affects reusing and binding connections.
	 *
	 * @param factory connection factory for creating the connection.
	 * @param transactionSupport the transaction support mode.
	 * @return an active Redis connection.
	 * @since 4.3
	 */
	public static RedisConnection getConnection(RedisConnectionFactory factory,
			TransactionSupport transactionSupport) {
		return doGetConnection(factory, true, false, transactionSupport);
	}

	/**
	 * Actually obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory}. Is aware of existing
	 * connections bound to the current transaction (when using a transaction manager) or the current thread (when binding
	 * a connection to a closure-scope). Will create a new {@link RedisConnection} otherwise, if {@code allowCreate} is
	 * {@literal true}. This method allows for re-entrance as {@link RedisConnectionHolder} keeps track of ref-count.
	 *
	 * @param factory connection factory for creating the connection.
	 * @param allowCreate whether a new (unbound) connection should be created when no connection can be found for the
	 *          current thread.
	 * @param bind binds the connection to the thread, in case one was created.
	 * @param transactionSupport whether transaction support is enabled.
	 * @return an active Redis connection.
	 * @deprecated since 4.3, for removal. Use
	 *             {@link #doGetConnection(RedisConnectionFactory, boolean, boolean, TransactionSupport)} instead.
	 */
	@Deprecated(since = "4.3", forRemoval = true)
	public static RedisConnection doGetConnection(RedisConnectionFactory factory, boolean allowCreate, boolean bind,
			boolean transactionSupport) {
		return doGetConnection(factory, allowCreate, bind, toTransactionSupport(transactionSupport));
	}

	/**
	 * Actually obtain a {@link RedisConnection} from the given {@link RedisConnectionFactory}. Is aware of existing
	 * connections bound to the current transaction (when using a transaction manager) or the current thread (when binding
	 * a connection to a closure-scope). Will create a new {@link RedisConnection} otherwise, if {@code allowCreate} is
	 * {@literal true}. This method allows for re-entrance of bound connections as {@link RedisConnectionHolder} keeps
	 * track of ref-count.
	 * <p>
	 * {@code transactionSupport} controls how transactions are considered:
	 * <ul>
	 * <li>{@link TransactionSupport#SYNCHRONIZED}: reuses a bound connection. Otherwise, if a Spring-managed
	 * transaction is active, binds the new connection to it and issues {@literal MULTI}, unless the transaction is
	 * read-only.</li>
	 * <li>{@link TransactionSupport#SUPPORTS}: reuses a bound connection, but never binds one to the
	 * transaction.</li>
	 * <li>{@link TransactionSupport#DISABLED}: like {@link TransactionSupport#SUPPORTS}, but ignores a
	 * transaction-bound connection and creates a new one. If {@code bind} is {@literal true}, the new connection replaces
	 * the transaction-bound one on the current thread until it is unbound.</li>
	 * </ul>
	 *
	 * @param factory connection factory for creating the connection.
	 * @param allowCreate whether a new connection should be created when no connection is bound to the current thread.
	 *          {@link TransactionSupport#DISABLED} always requires a new connection if the bound one belongs to a
	 *          transaction.
	 * @param bind binds the connection to the thread, in case one was created.
	 * @param transactionSupport the transaction support mode.
	 * @return an active Redis connection.
	 * @throws IllegalArgumentException if a new connection is required and {@code allowCreate} is {@literal false}.
	 * @since 4.3
	 */
	public static RedisConnection doGetConnection(RedisConnectionFactory factory, boolean allowCreate, boolean bind,
			TransactionSupport transactionSupport) {

		Assert.notNull(factory, "No RedisConnectionFactory specified");
		Assert.notNull(transactionSupport, "TransactionSupport must not be null");

		// Join a RedisTransactionManager transaction only if the template opted in.
		if (transactionSupport) {

			RedisConnectionHolder managedHolder = getManagedHolder(factory);

			if (managedHolder != null && managedHolder.hasConnection()) {

				if (bind) {
					balanceClosureHolder(factory);
				}

				return managedHolder.getRequiredConnection();
			}
		} else if (log.isDebugEnabled() && getManagedHolder(factory) != null) {
			log.debug("Transaction support disabled; not participating in RedisTransactionManager transaction");
		}

		RedisConnectionHolder conHolder = (RedisConnectionHolder) TransactionSynchronizationManager.getResource(factory);

		if (!transactionSupport.isEnabled() && conHolder != null && conHolder.isTransactionActive()) {
			return doGetSeparateConnection(factory, allowCreate, bind);
		}

		if (conHolder != null && (conHolder.hasConnection() || conHolder.isSynchronizedWithTransaction())) {
			conHolder.requested();
			if (!conHolder.hasConnection()) {
				log.debug("Fetching resumed Redis Connection from RedisConnectionFactory");
				conHolder.setConnection(fetchConnection(factory));
			}
			return conHolder.getRequiredConnection();
		}

		// Else we either got no holder or an empty thread-bound holder here.

		if (!allowCreate) {
			throw new IllegalArgumentException("No connection found and allowCreate = false");
		}

		log.debug("Fetching Redis Connection from RedisConnectionFactory");
		RedisConnection connection = fetchConnection(factory);

		boolean bindSynchronization = TransactionSynchronizationManager.isActualTransactionActive()
				&& transactionSupport.bindSynchronization();

		if (bind || bindSynchronization) {

			if (bindSynchronization && isActualNonReadonlyTransactionActive()) {
				connection = createConnectionSplittingProxy(connection, factory);
			}

			try {
				// Use same RedisConnection for further Redis actions within the transaction.
				// Thread-bound object will get removed by synchronization at transaction completion.
				RedisConnectionHolder holderToUse = conHolder;

				if (holderToUse == null) {
					holderToUse = new RedisConnectionHolder(connection);
				} else {
					holderToUse.setConnection(connection);
				}

				holderToUse.requested();

				// Consider callback-scope connection binding vs. transaction scope binding
				if (bindSynchronization) {
					potentiallyRegisterTransactionSynchronisation(holderToUse, factory);
				}

				if (holderToUse != conHolder) {
					TransactionSynchronizationManager.bindResource(factory, holderToUse);
				}
			} catch (RuntimeException ex) {
				// Unexpected exception from external delegation call -> close Connection and rethrow.
				releaseConnection(connection, factory);
				throw ex;
			}

			return connection;
		}

		return connection;
	}

	/**
	 * Obtain a connection that is not bound to the ongoing transaction. If {@code bind} is {@literal true}, the
	 * transaction-bound holder is suspended until the new connection is unbound again.
	 */
	private static RedisConnection doGetSeparateConnection(RedisConnectionFactory factory, boolean allowCreate,
			boolean bind) {

		if (!allowCreate) {
			throw new IllegalArgumentException(
					"Transaction-bound connection ignored due to TransactionSupport.DISABLED and allowCreate = false");
		}

		log.debug("Fetching Redis Connection outside of transaction from RedisConnectionFactory");
		RedisConnection connection = fetchConnection(factory);

		if (!bind) {
			return connection;
		}

		RedisConnectionHolder holder = new RedisConnectionHolder(connection);
		holder.setSuspended(suspendTransaction(factory));
		holder.requested();

		TransactionSynchronizationManager.bindResource(factory, holder);

		return connection;
	}

	private static RedisConnectionHolder suspendTransaction(RedisConnectionFactory factory) {
		return (RedisConnectionHolder) TransactionSynchronizationManager.unbindResource(factory);
	}

	private static void resumeTransaction(RedisConnectionFactory factory, @Nullable RedisConnectionHolder suspended) {

		if (suspended == null) {
			return;
		}

		TransactionSynchronizationManager.bindResource(factory, suspended);
	}

	private static TransactionSupport toTransactionSupport(boolean transactionSupport) {
		return transactionSupport ? TransactionSupport.SYNCHRONIZED : TransactionSupport.SUPPORTS;
	}

	/**
	 * Actually create a {@link RedisConnection} from the given {@link RedisConnectionFactory}.
	 *
	 * @param factory the {@link RedisConnectionFactory} to obtain RedisConnections from.
	 * @return a Redis Connection from the given {@link RedisConnectionFactory} (never {@literal null}).
	 * @see RedisConnectionFactory#getConnection()
	 */
	private static RedisConnection fetchConnection(RedisConnectionFactory factory) {
		return factory.getConnection();
	}

	private static void potentiallyRegisterTransactionSynchronisation(RedisConnectionHolder connectionHolder,
			final RedisConnectionFactory factory) {

		// Should go actually into RedisTransactionManager

		if (!connectionHolder.isTransactionActive()) {

			connectionHolder.setTransactionActive(true);
			connectionHolder.setSynchronizedWithTransaction(true);
			connectionHolder.requested();

			RedisConnection connection = connectionHolder.getRequiredConnection();
			boolean readOnly = TransactionSynchronizationManager.isCurrentTransactionReadOnly();

			if (!readOnly) {
				connection.multi();
			}

			TransactionSynchronizationManager
					.registerSynchronization(new RedisTransactionSynchronizer(connectionHolder, connection, factory, readOnly));
		}
	}

	private static boolean isActualNonReadonlyTransactionActive() {
		return TransactionSynchronizationManager.isActualTransactionActive()
				&& !TransactionSynchronizationManager.isCurrentTransactionReadOnly();
	}

	static RedisConnection createConnectionSplittingProxy(RedisConnection connection,
			RedisConnectionFactory factory) {

		ProxyFactory proxyFactory = new ProxyFactory(connection);

		proxyFactory.addAdvice(new ConnectionSplittingInterceptor(factory));
		proxyFactory.addInterface(RedisConnectionProxy.class);

		return (RedisConnection) proxyFactory.getProxy();
	}

	/**
	 * Closes the given {@link RedisConnection}, created via the given factory if not managed externally (i.e. not bound
	 * to the transaction).
	 *
	 * @param conn the Redis connection to close.
	 * @param factory the Redis factory that the connection was created with.
	 */
	public static void releaseConnection(@Nullable RedisConnection conn, RedisConnectionFactory factory) {
		if (conn == null) {
			return;
		}

		// Owned by RedisTransactionManager, closed at transaction completion.
		if (isManagedConnection(conn, factory)) {
			return;
		}

		RedisConnectionHolder conHolder = (RedisConnectionHolder) TransactionSynchronizationManager.getResource(factory);
		if (conHolder != null) {

			if (conHolder.isTransactionActive()) {
				if (connectionEquals(conHolder, conn)) {
					if (log.isDebugEnabled()) {
						log.debug("RedisConnection will be closed when transaction finished");
					}

					// It's the transactional Connection: Don't close it.
					conHolder.released();
					return;
				}

				// Not bound to the transaction, e.g. obtained with TransactionSupport.DISABLED or before a nested
				// SYNCHRONIZED template bound the transactional connection.
				doCloseConnection(conn);
				return;
			}

			// release transactional/read-only and non-transactional/non-bound connections.
			// transactional connections for read-only transactions get no synchronizer registered
			unbindConnection(factory);

			return;
		}

		doCloseConnection(conn);
	}

	/**
	 * Determine whether the given two RedisConnections are equal, asking the target {@link RedisConnection} in case of a
	 * proxy. Used to detect equality even if the user passed in a raw target Connection while the held one is a proxy.
	 *
	 * @param connectionHolder the {@link RedisConnectionHolder} for the held Connection (potentially a proxy)
	 * @param passedInConnection the {@link RedisConnection} passed-in by the user (potentially a target Connection without
	 *          proxy)
	 * @return whether the given Connections are equal
	 * @see #getTargetConnection
	 */
	private static boolean connectionEquals(RedisConnectionHolder connectionHolder, RedisConnection passedInConnection) {

		if (!connectionHolder.hasConnection()) {
			return false;
		}

		RedisConnection heldConnection = connectionHolder.getRequiredConnection();

		return heldConnection.equals(passedInConnection) || getTargetConnection(heldConnection).equals(passedInConnection);
	}

	/**
	 * Return the innermost target {@link RedisConnection} of the given {@link RedisConnection}. If the given
	 * {@link RedisConnection} is a proxy, it will be unwrapped until a non-proxy {@link RedisConnection} is found.
	 * Otherwise, the passed-in {@link RedisConnection} will be returned as-is.
	 *
	 * @param connection the {@link RedisConnection} proxy to unwrap
	 * @return the innermost target Connection, or the passed-in one if no proxy
	 * @see RedisConnectionProxy#getTargetConnection()
	 */
	private static RedisConnection getTargetConnection(RedisConnection connection) {

		RedisConnection connectionToUse = connection;

		while (connectionToUse instanceof RedisConnectionProxy proxy) {
			connectionToUse = proxy.getTargetConnection();
		}

		return connectionToUse;
	}

	/**
	 * Unbinds and closes the connection (if any) associated with the given factory from closure-scope. Considers ongoing
	 * transactions so transaction-bound connections aren't closed and reentrant closure-scope bound connections. Only the
	 * outer-most call to leads to releasing and closing the connection.
	 *
	 * @param factory Redis factory
	 */
	public static void unbindConnection(RedisConnectionFactory factory) {

		RedisConnectionHolder connectionHolder = (RedisConnectionHolder) TransactionSynchronizationManager
				.getResource(factory);

		if (connectionHolder == null) {
			return;
		}

		if (log.isDebugEnabled()) {
			log.debug("Unbinding Redis Connection");
		}

		if (connectionHolder.isTransactionActive()) {
			if (log.isDebugEnabled()) {
				log.debug("Redis Connection will be closed when outer transaction finished");
			}
		} else {

			RedisConnection connection = connectionHolder.getConnection();

			connectionHolder.released();

			if (!connectionHolder.isOpen()) {

				TransactionSynchronizationManager.unbindResourceIfPossible(factory);

				doCloseConnection(connection);
				resumeTransaction(factory, connectionHolder.getSuspended());
			}
		}

	}

	/**
	 * Return whether the given Redis connection is transactional, that is, bound to the current thread by Spring's
	 * transaction facilities.
	 *
	 * @param connection Redis connection to check
	 * @param connectionFactory Redis connection factory that the connection was created with
	 * @return whether the connection is transactional or not
	 */
	public static boolean isConnectionTransactional(RedisConnection connection,
			RedisConnectionFactory connectionFactory) {

		Assert.notNull(connectionFactory, "No RedisConnectionFactory specified");

		RedisConnectionHolder connectionHolder = (RedisConnectionHolder) TransactionSynchronizationManager
				.getResource(connectionFactory);

		return (connectionHolder != null && connectionEquals(connectionHolder, connection))
				|| isManagedConnection(connection, connectionFactory);
	}

	/**
	 * Count a bind on the closure-scope holder (if any), because the matching {@link #unbindConnection} releases it. E.g.
	 * a nested {@code SessionCallback} joining a {@link RedisTransactionManager} transaction must not close the connection
	 * of an outer {@code SessionCallback}.
	 */
	private static void balanceClosureHolder(RedisConnectionFactory factory) {

		RedisConnectionHolder conHolder = (RedisConnectionHolder) TransactionSynchronizationManager.getResource(factory);

		if (conHolder == null || conHolder.isTransactionActive()) {
			return;
		}

		conHolder.requested();
	}

	/**
	 * Return the holder bound by {@link RedisTransactionManager} for the given factory, if any.
	 */
	static @Nullable RedisConnectionHolder getManagedHolder(RedisConnectionFactory factory) {
		return (RedisConnectionHolder) TransactionSynchronizationManager
				.getResource(new TransactionalConnectionKey(factory));
	}

	/**
	 * Bind the {@link RedisTransactionManager} holder for the given factory to the current thread.
	 */
	static void bindManagedHolder(RedisConnectionFactory factory, RedisConnectionHolder holder) {
		TransactionSynchronizationManager.bindResource(new TransactionalConnectionKey(factory), holder);
	}

	/**
	 * Unbind the {@link RedisTransactionManager} holder for the given factory from the current thread.
	 *
	 * @return the unbound holder.
	 * @throws IllegalStateException if no holder is bound.
	 */
	static RedisConnectionHolder unbindManagedHolder(RedisConnectionFactory factory) {
		return (RedisConnectionHolder) TransactionSynchronizationManager
				.unbindResource(new TransactionalConnectionKey(factory));
	}

	/**
	 * Return whether the given connection is the one bound by {@link RedisTransactionManager}.
	 */
	private static boolean isManagedConnection(RedisConnection connection, RedisConnectionFactory factory) {

		RedisConnectionHolder managedHolder = getManagedHolder(factory);

		return managedHolder != null && connectionEquals(managedHolder, connection);
	}

	static void doCloseConnection(@Nullable RedisConnection connection) {

		if (connection == null) {
			return;
		}

		if (log.isDebugEnabled()) {
			log.debug("Closing Redis Connection");
		}

		try {
			connection.close();
		} catch (DataAccessException ex) {
			log.debug("Could not close Redis Connection", ex);
		} catch (Throwable ex) {
			log.debug("Unexpected exception on closing Redis Connection", ex);
		}
	}

	/**
	 * A {@link TransactionSynchronization} that makes sure that the associated {@link RedisConnection} is released after
	 * the transaction completes.
	 *
	 * @author Christoph Strobl
	 * @author Thomas Darimont
	 * @author Mark Paluch
	 */
	private record RedisTransactionSynchronizer(RedisConnectionHolder connectionHolder, RedisConnection connection,
			RedisConnectionFactory factory, boolean readOnly) implements TransactionSynchronization {

		@Override
		public void afterCompletion(int status) {

			try {
				if (!readOnly) {
					switch (status) {
						case TransactionSynchronization.STATUS_COMMITTED -> connection.exec();
						case TransactionSynchronization.STATUS_ROLLED_BACK, TransactionSynchronization.STATUS_UNKNOWN ->
							connection.discard();
					}
				}
			} finally {

				if (log.isDebugEnabled()) {
					log.debug("Closing bound connection after transaction completed with " + status);
				}

				connectionHolder.setTransactionActive(false);
				doCloseConnection(connection);
				TransactionSynchronizationManager.unbindResource(factory);
				connectionHolder.reset();
			}
		}

	}

	/**
	 * {@link MethodInterceptor} that invokes read-only commands on a new {@link RedisConnection} while read-write
	 * commands are queued on the bound connection.
	 *
	 * @author Christoph Strobl
	 * @author Mark Paluch
	 * @since 1.3
	 */
	static class ConnectionSplittingInterceptor implements MethodInterceptor {

		private final RedisConnectionFactory factory;
		private final @Nullable Method commandInterfaceMethod;

		public ConnectionSplittingInterceptor(RedisConnectionFactory factory) {
			this.factory = factory;
			this.commandInterfaceMethod = null;
		}

		private ConnectionSplittingInterceptor(RedisConnectionFactory factory, Method commandInterfaceMethod) {
			this.factory = factory;
			this.commandInterfaceMethod = commandInterfaceMethod;
		}

		@Override
		public @Nullable Object invoke(MethodInvocation invocation) throws Throwable {
			return intercept(invocation.getThis(), invocation.getMethod(), invocation.getArguments());
		}

		@SuppressWarnings("NullAway")
		public @Nullable Object intercept(@Nullable Object obj, Method method, Object[] args) throws Throwable {

			if (method.getName().equals("getTargetConnection")) {
				// Handle getTargetConnection method: return underlying RedisConnection.
				return obj;
			}

			Class<?> returnType = method.getReturnType();
			String returnTypeName = returnType.getSimpleName();

			// bridge keyCommands etc. to defer target invocations
			if (returnType.isInterface() && returnType.getPackageName().equals("org.springframework.data.redis.connection")
					&& returnTypeName.startsWith("Redis") && returnTypeName.endsWith("Commands")) {

				ProxyFactory proxyFactory = new ProxyFactory(ReflectionUtils.invokeMethod(method, obj));

				proxyFactory.addAdvice(new ConnectionSplittingInterceptor(factory, method));
				proxyFactory.addInterface(RedisConnectionProxy.class);
				proxyFactory.addInterface(returnType);

				return proxyFactory.getProxy();
			}

			RedisCommand commandToExecute = RedisCommand.failsafeCommandLookup(method.getName());

			if (isPotentiallyThreadBoundCommand(commandToExecute)) {

				if (log.isDebugEnabled()) {
					log.debug("Invoke '%s' on bound connection".formatted(method.getName()));
				}

				return invoke(method, obj, args);
			}

			if (log.isDebugEnabled()) {
				log.debug("Invoke '%s' on unbound connection".formatted(method.getName()));
			}

			RedisConnection connection = factory.getConnection();
			Object target = connection;
			try {

				if (commandInterfaceMethod != null) {
					target = ReflectionUtils.invokeMethod(commandInterfaceMethod, connection);
				}

				return invoke(method, target, args);
			} finally {
				// properly close the unbound connection after executing command
				if (!connection.isClosed()) {
					doCloseConnection(connection);
				}
			}
		}

		private Object invoke(Method method, Object target, Object[] args) throws Throwable {

			try {
				return method.invoke(target, args);
			} catch (InvocationTargetException ex) {
				throw ex.getCause();
			}
		}

		private boolean isPotentiallyThreadBoundCommand(RedisCommand command) {
			return RedisCommand.UNKNOWN.equals(command) || !command.isReadonly();
		}

	}

	/**
	 * Resource holder wrapping a {@link RedisConnection}. {@link RedisConnectionUtils} binds instances of this class to
	 * the thread, for a specific {@link RedisConnectionFactory}.
	 *
	 * @author Christoph Strobl
	 * @author Mark Paluch
	 */
	static class RedisConnectionHolder extends ResourceHolderSupport {

		@Nullable private RedisConnection connection;

		private boolean transactionActive = false;

		@Nullable private RedisConnectionHolder suspended;

		/**
		 * Create a new RedisConnectionHolder for the given Redis Connection assuming that there is no ongoing transaction.
		 *
		 * @param connection the Redis Connection to hold.
		 */
		public RedisConnectionHolder(RedisConnection connection) {
			this.connection = connection;
		}

		/**
		 * Return whether this holder currently has a {@link RedisConnection}.
		 */
		protected boolean hasConnection() {
			return this.connection != null;
		}

		public @Nullable RedisConnection getConnection() {
			return this.connection;
		}

		public RedisConnection getRequiredConnection() {

			RedisConnection connection = getConnection();

			if (connection == null) {
				throw new IllegalStateException("No active RedisConnection");
			}

			return connection;
		}

		/**
		 * Override the existing {@link RedisConnection} handle with the given {@link RedisConnection}. Reset the handle if
		 * given {@literal null}.
		 * <p>
		 * Used for releasing the Connection on suspend (with a {@literal null} argument) and setting a fresh Connection on
		 * resume.
		 */
		protected void setConnection(@Nullable RedisConnection connection) {
			this.connection = connection;
		}

		/**
		 * Set whether this holder represents an active, managed transaction.
		 *
		 * @see org.springframework.transaction.PlatformTransactionManager
		 */
		protected void setTransactionActive(boolean transactionActive) {
			this.transactionActive = transactionActive;
		}

		/**
		 * Return whether this holder represents an active, managed transaction.
		 */
		protected boolean isTransactionActive() {
			return this.transactionActive;
		}

		void setSuspended(@Nullable RedisConnectionHolder suspended) {
			this.suspended = suspended;
		}

		@Nullable
		RedisConnectionHolder getSuspended() {
			return this.suspended;
		}

		/**
		 * Releases the current Connection held by this ConnectionHolder.
		 * <p>
		 * This is necessary for ConnectionHandles that expect "Connection borrowing", where each returned Connection is
		 * only temporarily leased and needs to be returned once the data operation is done, to make the Connection
		 * available for other operations within the same transaction.
		 */
		@Override
		public void released() {
			super.released();
			if (!isOpen()) {
				setConnection(null);
			}
		}

		@Override
		public void clear() {
			super.clear();
			this.transactionActive = false;
		}

	}

	/**
	 * Resource key under which {@link RedisTransactionManager} binds its {@link RedisConnectionHolder}. Separate from the
	 * {@link RedisConnectionFactory} key, so only templates with transaction support join the transaction.
	 *
	 * @param factory the connection factory of the transaction manager.
	 */
	private record TransactionalConnectionKey(RedisConnectionFactory factory) {
	}

	/**
	 * Subinterface of {@link RedisConnection} to be implemented by {@link RedisConnection} proxies. Allows access to the
	 * underlying target {@link RedisConnection}.
	 *
	 * @see RedisConnectionUtils#getTargetConnection(RedisConnection)
	 * @since 2.4.2
	 */
	public interface RedisConnectionProxy extends RedisConnection, RawTargetAccess {

		/**
		 * Return the target {@link RedisConnection} of this proxy.
		 * <p>
		 * This will typically be the native driver {@link RedisConnection} or a wrapper from a connection pool.
		 *
		 * @return the underlying {@link RedisConnection} (never {@literal null}).
		 */
		RedisConnection getTargetConnection();

	}

}
