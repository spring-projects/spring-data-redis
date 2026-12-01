/*
 * Copyright 2026-present the original author or authors.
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

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.convert.ConversionService;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.RedisKeyValueAdapter.EnableKeyspaceEvents;
import org.springframework.data.redis.core.RedisKeyValueAdapter.ShadowCopy;
import org.springframework.data.redis.core.convert.MappingRedisConverter.BinaryKeyspaceIdentifier;
import org.springframework.data.redis.listener.KeyExpirationEventMessageListener;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.util.Assert;
import org.springframework.util.ObjectUtils;

/**
 * Keyspace event infrastructure publishing {@link RedisKeyExpiredEvent}s for expired keys. Owns the
 * {@link RedisMessageListenerContainer} (managed or externally provided), the {@link KeyExpirationEventMessageListener}
 * activated according to {@link EnableKeyspaceEvents}, and the lifecycle of both. Expired keys are handed to the
 * {@link ExpiredObjectHandler} of their keyspace as resolved by {@link KeyValueAdapterResolver}.
 *
 * @author Mark Paluch
 * @since 4.3
 */
class RedisKeyValueExpirations {

	private final Log logger = LogFactory.getLog(getClass());
	private final AtomicReference<State> state = new AtomicReference<>(State.CREATED);
	private final RedisOperations<?, ?> redisOps;
	private final KeyValueAdapterResolver adapterResolver;
	private final ConversionService conversionService;

	private @Nullable RedisMessageListenerContainer messageListenerContainer;
	private boolean managedListenerContainer = true;
	private final AtomicReference<KeyExpirationEventMessageListener> expirationListener = new AtomicReference<>(null);
	private @Nullable ApplicationEventPublisher eventPublisher;

	private EnableKeyspaceEvents enableKeyspaceEvents = EnableKeyspaceEvents.OFF;
	private @Nullable String keyspaceNotificationsConfigParameter = null;
	private ShadowCopy shadowCopy = ShadowCopy.DEFAULT;

	/**
	 * @param redisOps must be a {@link RedisTemplate} to create a managed {@link RedisMessageListenerContainer}.
	 * @param adapterResolver resolves the {@link ExpiredObjectHandler} for expired keys.
	 * @param conversionService converts keyspace, id and channel of keyspace events.
	 */
	RedisKeyValueExpirations(RedisOperations<?, ?> redisOps, KeyValueAdapterResolver adapterResolver,
			ConversionService conversionService) {

		this.redisOps = redisOps;
		this.adapterResolver = adapterResolver;
		this.conversionService = conversionService;
	}

	void setEnableKeyspaceEvents(EnableKeyspaceEvents enableKeyspaceEvents) {
		this.enableKeyspaceEvents = enableKeyspaceEvents;
	}

	/**
	 * Use an external {@link RedisMessageListenerContainer} that is not destroyed along with this object.
	 *
	 * @throws IllegalStateException if a managed container was already initialized.
	 */
	void setMessageListenerContainer(RedisMessageListenerContainer messageListenerContainer) {

		Assert.notNull(messageListenerContainer, "RedisMessageListenerContainer must not be null");

		if (this.managedListenerContainer && this.messageListenerContainer != null) {
			throw new IllegalStateException(
					"Cannot set RedisMessageListenerContainer after initializing a managed RedisMessageListenerContainer instance");
		}

		this.managedListenerContainer = false;
		this.messageListenerContainer = messageListenerContainer;
	}

	void setKeyspaceNotificationsConfigParameter(@Nullable String keyspaceNotificationsConfigParameter) {
		this.keyspaceNotificationsConfigParameter = keyspaceNotificationsConfigParameter;
	}

	void setShadowCopy(ShadowCopy shadowCopy) {
		this.shadowCopy = shadowCopy;
	}

	void setApplicationEventPublisher(ApplicationEventPublisher eventPublisher) {
		this.eventPublisher = eventPublisher;
	}

	@Nullable
	KeyExpirationEventMessageListener getExpirationListener() {
		return this.expirationListener.get();
	}

	/**
	 * Initialize the managed {@link RedisMessageListenerContainer} unless an external container was set or the managed
	 * container is already initialized.
	 */
	void afterPropertiesSet() {

		if (this.managedListenerContainer && this.messageListenerContainer == null) {
			initMessageListenerContainer();
		}
	}

	boolean isRunning() {
		return State.STARTED.equals(this.state.get());
	}

	/**
	 * Start the {@link RedisMessageListenerContainer} and, for {@link EnableKeyspaceEvents#ON_STARTUP}, the expiration
	 * listener. Has no effect unless created or stopped.
	 */
	void start() {

		State current = this.state.getAndUpdate(state -> isCreatedOrStopped(state) ? State.STARTING : state);

		if (isCreatedOrStopped(current)) {

			if (this.redisOps != null) {
				afterPropertiesSet();
			}

			Assert.state(messageListenerContainer != null, "MessageListenerContainer must not be null");
			messageListenerContainer.start();

			if (ObjectUtils.nullSafeEquals(EnableKeyspaceEvents.ON_STARTUP, this.enableKeyspaceEvents)) {
				initKeyExpirationListener(this.messageListenerContainer);
			}

			this.state.set(State.STARTED);
		}
	}

	/**
	 * Destroy the expiration listener and stop the {@link RedisMessageListenerContainer}. Has no effect unless started.
	 */
	void stop() {

		if (state.compareAndSet(State.STARTED, State.STOPPING)) {

			KeyExpirationEventMessageListener listener = this.expirationListener.get();
			if (listener != null) {

				if (this.expirationListener.compareAndSet(listener, null)) {
					try {
						listener.destroy();
					} catch (Exception e) {
						logger.warn("Could not destroy KeyExpirationEventMessageListener", e);
					}
				}
			}

			if (messageListenerContainer != null) {
				messageListenerContainer.stop();
			}
			state.set(State.STOPPED);
		}
	}

	/**
	 * {@link #stop() Stop} and destroy a managed {@link RedisMessageListenerContainer}.
	 */
	void destroy() throws Exception {

		stop();

		if (this.managedListenerContainer && this.messageListenerContainer != null) {
			this.messageListenerContainer.destroy();
			this.messageListenerContainer = null;
		}

		this.state.set(State.DESTROYED);
	}

	/**
	 * Initialize the expiration listener for {@link EnableKeyspaceEvents#ON_DEMAND} on the first expiring write.
	 * Idempotent.
	 *
	 * @param expiring whether the written entity expires, evaluated only while activation is pending.
	 */
	@SuppressWarnings("NullAway")
	void onWrite(BooleanSupplier expiring) {

		if (ObjectUtils.nullSafeEquals(EnableKeyspaceEvents.ON_DEMAND, enableKeyspaceEvents)
				&& this.expirationListener.get() == null && expiring.getAsBoolean()) {
			initKeyExpirationListener(this.messageListenerContainer);
		}
	}

	/**
	 * @return whether to store shadow copies of expiring entities. {@link ShadowCopy#DEFAULT} keeps them while the
	 *         expiration listener is active.
	 */
	boolean keepShadowCopy() {

		return switch (shadowCopy) {
			case OFF -> false;
			case ON -> true;
			default -> this.expirationListener.get() != null;
		};
	}

	private void initMessageListenerContainer() {

		this.messageListenerContainer = new RedisMessageListenerContainer();
		this.messageListenerContainer.setConnectionFactory(((RedisTemplate<?, ?>) redisOps).getRequiredConnectionFactory());
		this.messageListenerContainer.afterPropertiesSet();
	}

	private static boolean isCreatedOrStopped(@Nullable State state) {
		return State.CREATED.equals(state) || State.STOPPED.equals(state);
	}

	private void initKeyExpirationListener(RedisMessageListenerContainer messageListenerContainer) {

		if (this.expirationListener.get() == null) {
			MappingExpirationListener listener = new MappingExpirationListener(messageListenerContainer, this.adapterResolver,
					this.conversionService);

			listener.setKeyspaceNotificationsConfigParameter(keyspaceNotificationsConfigParameter);

			if (this.eventPublisher != null) {
				listener.setApplicationEventPublisher(this.eventPublisher);
			}

			if (this.expirationListener.compareAndSet(null, listener)) {
				listener.init();
			}
		}

	}

	/**
	 * Lifecycle state of this factory.
	 */
	enum State {
		CREATED, STARTING, STARTED, STOPPING, STOPPED, DESTROYED;
	}

	/**
	 * {@link MessageListener} implementation used to capture Redis keyspace notifications. Hands expired keys to the
	 * {@link ExpiredObjectHandler} of the keyspace to provide the expired object as part of the published
	 * {@link RedisKeyExpiredEvent}.
	 *
	 * @author Christoph Strobl
	 * @author Mark Paluch
	 * @since 1.7
	 */
	static class MappingExpirationListener extends KeyExpirationEventMessageListener {

		private final KeyValueAdapterResolver adapterResolver;
		private final ConversionService conversionService;

		/**
		 * Creates new {@link MappingExpirationListener}.
		 */
		MappingExpirationListener(RedisMessageListenerContainer listenerContainer, KeyValueAdapterResolver adapterResolver,
				ConversionService conversionService) {

			super(listenerContainer);
			this.adapterResolver = adapterResolver;
			this.conversionService = conversionService;
		}

		@Override
		@SuppressWarnings("NullAway")
		public void onMessage(Message message, byte @Nullable [] pattern) {

			if (!isKeyExpirationMessage(message)) {
				return;
			}

			byte[] key = message.getBody();
			BinaryKeyspaceIdentifier identifier = BinaryKeyspaceIdentifier.of(key);
			String keyspace = conversionService.convert(identifier.getKeyspace(), String.class);
			String id = conversionService.convert(identifier.getId(), String.class);

			Object value = adapterResolver.resolveAdapter(keyspace) instanceof ExpiredObjectHandler handler
					? handler.handleExpired(keyspace, id)
					: null;

			byte[] channelAsBytes = message.getChannel();

			String channel = !ObjectUtils.isEmpty(channelAsBytes) ? conversionService.convert(channelAsBytes, String.class)
					: null;

			publishEvent(new RedisKeyExpiredEvent<>(channel, key, value));
		}

		private boolean isKeyExpirationMessage(Message message) {
			return BinaryKeyspaceIdentifier.isValid(message.getBody());
		}
	}

}
