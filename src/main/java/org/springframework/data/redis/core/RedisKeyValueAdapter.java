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

import java.util.Collection;
import java.util.List;
import java.util.Map.Entry;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.BeansException;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ApplicationListener;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.convert.ConversionService;
import org.springframework.data.keyvalue.core.AbstractKeyValueAdapter;
import org.springframework.data.keyvalue.core.KeyValueAdapter;
import org.springframework.data.keyvalue.core.query.KeyValueQuery;
import org.springframework.data.redis.core.convert.KeyspaceConfiguration;
import org.springframework.data.redis.core.convert.RedisConverter;
import org.springframework.data.redis.core.convert.RedisCustomConversions;
import org.springframework.data.redis.core.convert.RedisData;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.core.mapping.RedisPersistentEntity;
import org.springframework.data.redis.listener.KeyExpirationEventMessageListener;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.util.CloseableIterator;
import org.springframework.data.util.Streamable;
import org.springframework.util.Assert;
import org.springframework.util.ClassUtils;

/**
 * Redis specific {@link KeyValueAdapter} implementation. Uses binary codec to read/write data from/to Redis. Objects
 * are stored in a Redis Hash using the value of {@link RedisHash}, the {@link KeyspaceConfiguration} or just
 * {@link Class#getName()} as a prefix. <br />
 * <strong>Example</strong>
 *
 * <pre>
 * <code>
 * &#64;RedisHash("persons")
 * class Person {
 *   &#64;Id String id;
 *   String name;
 * }
 *
 *
 *         prefix              ID
 *           |                 |
 *           V                 V
 * hgetall persons:5d67b7e1-8640-4475-beeb-c666fab4c0e5
 * 1) id
 * 2) 5d67b7e1-8640-4475-beeb-c666fab4c0e5
 * 3) name
 * 4) Rand al'Thor
 * </code>
 * </pre>
 *
 * <br />
 * The {@link KeyValueAdapter} is <strong>not</strong> intended to store simple types such as {@link String} values.
 * Please use {@link RedisTemplate} for this purpose.
 *
 * @author Christoph Strobl
 * @author Mark Paluch
 * @author Andrey Muchnik
 * @author John Blum
 * @since 1.7
 */
public class RedisKeyValueAdapter extends AbstractKeyValueAdapter
		implements InitializingBean, SmartLifecycle, ApplicationContextAware, ApplicationListener<RedisKeyspaceEvent> {

	private final RedisOperations<?, ?> redisOps;
	private final RedisConverter converter;
	private final KeyValueAdapterResolver adapterResolver;
	private final RedisKeyValueExpirations expirations;

	@SuppressWarnings("NullAway")
	protected RedisKeyValueAdapter() {
		// I'm here for the sole sake of CDI
		this.redisOps = null;
		this.converter = null;
		this.adapterResolver = null;
		this.expirations = null;
	}

	/**
	 * Creates new {@link RedisKeyValueAdapter} with default {@link RedisMappingContext} and default
	 * {@link RedisCustomConversions}.
	 *
	 * @param redisOps must not be {@literal null}.
	 */
	public RedisKeyValueAdapter(RedisOperations<?, ?> redisOps) {
		this(redisOps, new RedisMappingContext());
	}

	/**
	 * Creates new {@link RedisKeyValueAdapter} with default {@link RedisCustomConversions}.
	 *
	 * @param redisOps must not be {@literal null}.
	 * @param mappingContext must not be {@literal null}.
	 */
	public RedisKeyValueAdapter(RedisOperations<?, ?> redisOps, RedisMappingContext mappingContext) {
		this(redisOps, mappingContext, new RedisCustomConversions());
	}

	/**
	 * Creates new {@link RedisKeyValueAdapter}.
	 *
	 * @param redisOps must not be {@literal null}.
	 * @param mappingContext must not be {@literal null}.
	 * @param customConversions can be {@literal null}.
	 * @since 2.0
	 */
	public RedisKeyValueAdapter(RedisOperations<?, ?> redisOps, RedisMappingContext mappingContext,
			org.springframework.data.convert.@Nullable CustomConversions customConversions) {

		this(redisOps, new RedisHashStore(redisOps, mappingContext, customConversions));
	}

	/**
	 * Creates new {@link RedisKeyValueAdapter} with specific {@link RedisConverter}.
	 *
	 * @param redisOps must not be {@literal null}.
	 * @param redisConverter must not be {@literal null}.
	 */
	public RedisKeyValueAdapter(RedisOperations<?, ?> redisOps, RedisConverter redisConverter) {
		this(redisOps, new RedisHashStore(redisOps, redisConverter));
	}

	RedisKeyValueAdapter(RedisOperations<?, ?> redisOps, RedisHashStore store) {

		Assert.notNull(redisOps, "RedisOperations must not be null");
		Assert.notNull(store, "RedisHashStore must not be null");

		this.redisOps = redisOps;
		this.converter = store.getConverter();
		this.adapterResolver = store;
		this.expirations = new RedisKeyValueExpirations(redisOps, this.adapterResolver,
				this.converter.getConversionService());
		store.setShadowCopyEnabled(expirations::keepShadowCopy);
	}

	/**
	 * Configure usage of {@link KeyExpirationEventMessageListener}.
	 *
	 * @since 1.8
	 */
	public void setEnableKeyspaceEvents(EnableKeyspaceEvents enableKeyspaceEvents) {
		expirations.setEnableKeyspaceEvents(enableKeyspaceEvents);
	}

	/**
	 * Configure a {@link RedisMessageListenerContainer} to listen for Keyspace expiry events. The container can only be
	 * set when this bean hasn't been yet {@link #afterPropertiesSet() initialized}.
	 *
	 * @param messageListenerContainer the container to use.
	 * @since 2.7.2
	 * @throws IllegalStateException when trying to set a {@link RedisMessageListenerContainer} after
	 *           {@link #afterPropertiesSet()} has been called to initialize a managed container instance.
	 */
	public void setMessageListenerContainer(RedisMessageListenerContainer messageListenerContainer) {
		expirations.setMessageListenerContainer(messageListenerContainer);
	}

	/**
	 * Configure the {@literal notify-keyspace-events} property if not already set. Use an empty {@link String} or
	 * {@literal null} to retain existing server settings.
	 *
	 * @param keyspaceNotificationsConfigParameter can be {@literal null}.
	 * @since 1.8
	 */
	public void setKeyspaceNotificationsConfigParameter(String keyspaceNotificationsConfigParameter) {
		expirations.setKeyspaceNotificationsConfigParameter(keyspaceNotificationsConfigParameter);
	}

	/**
	 * Configure storage of phantom keys (shadow copies) of expiring entities.
	 *
	 * @param shadowCopy must not be {@literal null}.
	 * @since 2.3
	 */
	public void setShadowCopy(ShadowCopy shadowCopy) {
		expirations.setShadowCopy(shadowCopy);
	}

	/**
	 * Get the {@link RedisConverter} in use.
	 *
	 * @return never {@literal null}.
	 */
	public RedisConverter getConverter() {
		return this.converter;
	}

	RedisKeyValueExpirations getExpirations() {
		return this.expirations;
	}

	@Override
	@SuppressWarnings("NullAway")
	public @Nullable Object put(Object id, Object item, String keyspace) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		expirations.onWrite(() -> expires(item));

		return adapter.put(id, item, keyspace);
	}

	@SuppressWarnings("NullAway")
	private boolean expires(Object item) {

		if (item instanceof RedisData data) {
			return data.getTimeToLive() != null && data.getTimeToLive() > 0;
		}

		RedisPersistentEntity<?> entity = item instanceof Collection ? null
				: converter.getMappingContext().getPersistentEntity(item.getClass());
		Long ttl = entity != null ? entity.getTimeToLiveAccessor().getTimeToLive(item) : null;

		return ttl != null && ttl > 0;
	}

	@Override
	public boolean contains(Object id, String keyspace) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.contains(id, keyspace);
	}

	@Override
	public @Nullable Object get(Object id, String keyspace) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.get(id, keyspace);
	}

	@Override
	public <T> @Nullable T get(Object id, String keyspace, Class<T> type) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.get(id, keyspace, type);
	}

	@Override
	public @Nullable Object delete(Object id, String keyspace) {
		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.delete(id, keyspace);
	}

	@Override
	@SuppressWarnings("NullAway")
	public <T> @Nullable T delete(Object id, String keyspace, Class<T> type) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.delete(id, keyspace, type);
	}

	@Override
	public List<Object> getAllOf(String keyspace) {
		return getAllOf(keyspace, Object.class, -1, -1);
	}

	@Override
	public <T> List<T> getAllOf(String keyspace, Class<T> type) {
		return getAllOf(keyspace, type, -1, -1);
	}

	/**
	 * Get all elements for given keyspace.
	 *
	 * @param keyspace the keyspace to fetch entities from.
	 * @param type the desired target type.
	 * @param offset index value to start reading.
	 * @param rows maximum number or entities to return.
	 * @return never {@literal null}.
	 * @since 2.5
	 */
	public <T> List<T> getAllOf(String keyspace, Class<T> type, long offset, int rows) {

		KeyValueQuery<?> query = new KeyValueQuery<>();
		query.setOffset(offset);
		query.setRows(rows);

		return Streamable.of(adapterResolver.resolveAdapter(keyspace).find(query, keyspace, type)).toList();
	}

	@Override
	public <T> Iterable<T> find(KeyValueQuery<?> query, String keyspace, Class<T> type) {
		return adapterResolver.resolveAdapter(keyspace).find(query, keyspace, type);
	}

	@Override
	public Collection<?> find(KeyValueQuery<?> query, String keyspace) {
		return Streamable.of(adapterResolver.resolveAdapter(keyspace).find(query, keyspace, Object.class)).toList();
	}

	@Override
	public long count(KeyValueQuery<?> query, String keyspace) {
		return adapterResolver.resolveAdapter(keyspace).count(query, keyspace);
	}

	@Override
	@SuppressWarnings("NullAway")
	public void deleteAllOf(String keyspace) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		adapter.deleteAllOf(keyspace);
	}

	@Override
	public CloseableIterator<Entry<Object, Object>> entries(String keyspace) {
		throw new UnsupportedOperationException("Not yet implemented");
	}

	@Override
	public long count(String keyspace) {

		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);
		return adapter.count(keyspace);
	}

	public void clear() {
		// nothing to do
	}

	@Override
	public boolean isRunning() {
		return expirations.isRunning();
	}

	/**
	 * @see InitializingBean#afterPropertiesSet()
	 * @since 1.8
	 */
	@Override
	public void afterPropertiesSet() {
		expirations.afterPropertiesSet();
	}

	@Override
	public void start() {
		expirations.start();
	}

	@Override
	public void stop() {
		expirations.stop();
	}

	public void destroy() throws Exception {
		expirations.destroy();
	}

	@Override
	public void onApplicationEvent(RedisKeyspaceEvent event) {
		// just a customization hook
	}

	@Override
	public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
		expirations.setApplicationEventPublisher(applicationContext);
	}

	@SuppressWarnings("NullAway")
	public void update(PartialUpdate<?> update) {

		String keyspace = converter.getMappingContext().getRequiredPersistentEntity(update.getTarget())
				.getRequiredKeySpace();
		KeyValueAdapter adapter = adapterResolver.resolveAdapter(keyspace);

		if (!(adapter instanceof RedisKeyValueStore store)) {
			throw new UnsupportedOperationException(
					"%s does not support partial updates".formatted(ClassUtils.getShortName(adapter.getClass())));
		}

		store.update(update);
	}

	/**
	 * Execute {@link RedisCallback} via underlying {@link RedisOperations}.
	 *
	 * @param callback must not be {@literal null}.
	 * @see RedisOperations#execute(RedisCallback)
	 */
	public <T> @Nullable T execute(RedisCallback<T> callback) {
		return redisOps.execute(callback);
	}

	/**
	 * Creates a new {@code byte[] key} using the given {@link String keyspace} and {@link String id}.
	 *
	 * @param keyspace {@link String name} of the Redis {@literal keyspace}.
	 * @param id {@link String} identifying the key.
	 * @return a {@code byte[]} constructed from the {@link String keyspace} and {@link String id}.
	 */
	public byte[] createKey(String keyspace, String id) {
		return toBytes(keyspace + ":" + id);
	}

	/**
	 * Convert given source to binary representation using the underlying {@link ConversionService}.
	 */
	@SuppressWarnings("NullAway")
	public byte[] toBytes(Object source) {
		return source instanceof byte[] bytes ? bytes : getConverter().getConversionService().convert(source, byte[].class);
	}

	/**
	 * @author Christoph Strobl
	 * @since 1.8
	 */
	public enum EnableKeyspaceEvents {

		/**
		 * Initializes the {@link KeyExpirationEventMessageListener} on startup.
		 */
		ON_STARTUP,

		/**
		 * Initializes the {@link KeyExpirationEventMessageListener} on first insert having expiration time set.
		 */
		ON_DEMAND,

		/**
		 * Turn {@link KeyExpirationEventMessageListener} usage off. No expiration events will be received.
		 */
		OFF

	}

	/**
	 * Configuration flag controlling storage of phantom keys (shadow copies) of expiring entities to read them later when
	 * publishing {@link RedisKeyspaceEvent}.
	 *
	 * @author Christoph Strobl
	 * @since 2.4
	 */
	public enum ShadowCopy {

		/**
		 * Store shadow copies of expiring entities depending on the {@link EnableKeyspaceEvents}.
		 */
		DEFAULT,

		/**
		 * Store shadow copies of expiring entities.
		 */
		ON,

		/**
		 * Do not store shadow copies.
		 */
		OFF

	}

}
