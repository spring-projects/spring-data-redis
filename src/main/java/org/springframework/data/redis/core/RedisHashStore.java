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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.jspecify.annotations.Nullable;

import org.springframework.data.geo.Circle;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.keyvalue.core.KeyValueAdapter;
import org.springframework.data.keyvalue.core.SortAccessor;
import org.springframework.data.keyvalue.core.SpelSortAccessor;
import org.springframework.data.keyvalue.core.query.KeyValueQuery;
import org.springframework.data.mapping.PersistentPropertyAccessor;
import org.springframework.data.mapping.PersistentPropertyPath;
import org.springframework.data.mapping.model.ConvertingPropertyAccessor;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisGeoCommands.GeoLocation;
import org.springframework.data.redis.connection.RedisGeoCommands.GeoRadiusCommandArgs;
import org.springframework.data.redis.connection.util.ByteArrayWrapper;
import org.springframework.data.redis.core.PartialUpdate.PropertyUpdate;
import org.springframework.data.redis.core.PartialUpdate.UpdateCommand;
import org.springframework.data.redis.core.convert.*;
import org.springframework.data.redis.core.convert.MappingRedisConverter.BinaryKeyspaceIdentifier;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.core.mapping.RedisPersistentEntity;
import org.springframework.data.redis.core.mapping.RedisPersistentProperty;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.repository.query.RedisOperationChain;
import org.springframework.data.redis.repository.query.RedisOperationChain.NearPath;
import org.springframework.data.redis.repository.query.RedisOperationChain.PathAndValue;
import org.springframework.data.redis.util.ByteUtils;
import org.springframework.data.util.CloseableIterator;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.util.Assert;
import org.springframework.util.ClassUtils;
import org.springframework.util.CollectionUtils;

/**
 * Redis Hash-based {@link RedisKeyValueStore} implementation for storing objects as Redis hashes. Objects are converted
 * into a {@link RedisDocument} by {@link MappingRedisConverter} and laid out as hash fields by a {@link HashDialect}.
 * <p>
 * This class additionally implements the {@link KeyValueAdapter} contract for easier usage. The hash key uses the value
 * of {@link RedisHash}, the {@link KeyspaceConfiguration} or {@link Class#getName()} as prefix.
 * <p>
 * Maintains the keyspace set, secondary indexes and phantom keys (shadow copies) of expiring entries. Queries select
 * identifiers from secondary indexes. Stores the same hash as {@link RedisKeyValueAdapter} for the same object.
 *
 * @author Mark Paluch
 * @since 4.3
 * @see RedisHash
 * @see RedisKeyValueAdapter
 */
public class RedisHashStore
		implements RedisKeyValueStore, KeyValueAdapter, ExpiredObjectHandler, KeyValueAdapterResolver {

	/**
	 * Time To Live in seconds that phantom keys should live longer than the actual key.
	 */
	private static final int PHANTOM_KEY_TTL = 300;

	private final RedisOperations<?, ?> operations;
	private final RedisConverter converter;
	private final HashDialect dialect;
	private final SortAccessor<Comparator<?>> sortAccessor = new SpelSortAccessor(new SpelExpressionParser());

	private IndexResolver indexResolver;
	private ShadowCopyEnabled shadowCopyEnabled = () -> true;

	/**
	 * Create a new {@code RedisHashStore} with default {@link RedisMappingContext} and default
	 * {@link RedisCustomConversions}.
	 *
	 * @param operations must not be {@literal null}.
	 */
	public RedisHashStore(RedisOperations<?, ?> operations) {
		this(operations, new RedisMappingContext());
	}

	/**
	 * Create a new {@code RedisHashStore} with default {@link RedisCustomConversions}.
	 *
	 * @param operations must not be {@literal null}.
	 * @param mappingContext must not be {@literal null}.
	 */
	public RedisHashStore(RedisOperations<?, ?> operations, RedisMappingContext mappingContext) {
		this(operations, mappingContext, new RedisCustomConversions());
	}

	/**
	 * Create a new {@code RedisHashStore}.
	 *
	 * @param operations must not be {@literal null}.
	 * @param mappingContext must not be {@literal null}.
	 * @param customConversions can be {@literal null}.
	 */
	public RedisHashStore(RedisOperations<?, ?> operations, RedisMappingContext mappingContext,
			org.springframework.data.convert.@Nullable CustomConversions customConversions) {
		this(operations, createConverter(operations, mappingContext, customConversions));
	}

	/**
	 * Create a new {@code RedisHashStore} with a specific {@link MappingRedisConverter}.
	 *
	 * @param operations must not be {@literal null}.
	 * @param redisConverter must not be {@literal null}.
	 */
	public RedisHashStore(RedisOperations<?, ?> operations, RedisConverter redisConverter) {

		Assert.notNull(operations, "RedisOperations must not be null");
		Assert.notNull(redisConverter, "MappingRedisConverter must not be null");

		this.operations = operations;
		this.converter = redisConverter;
		this.dialect = new SimpleRedisHashDialect(redisConverter);
		this.indexResolver = new PathIndexResolver(redisConverter.getMappingContext());
	}

	private static RedisConverter createConverter(RedisOperations<?, ?> redisOps, RedisMappingContext mappingContext,
			org.springframework.data.convert.@Nullable CustomConversions customConversions) {

		Assert.notNull(redisOps, "RedisOperations must not be null");
		Assert.notNull(mappingContext, "RedisMappingContext must not be null");

		MappingRedisConverter mappingConverter = new MappingRedisConverter(mappingContext,
				new PathIndexResolver(mappingContext), new ReferenceResolverImpl(redisOps));

		mappingConverter.setCustomConversions(customConversions == null ? new RedisCustomConversions() : customConversions);
		mappingConverter.afterPropertiesSet();

		return mappingConverter;
	}

	void setShadowCopyEnabled(ShadowCopyEnabled shadowCopyEnabled) {
		this.shadowCopyEnabled = shadowCopyEnabled;
	}

	/**
	 * Get the {@link MappingRedisConverter} in use.
	 *
	 * @return never {@literal null}.
	 */
	public RedisConverter getConverter() {
		return this.converter;
	}

	/**
	 * Configure the {@link IndexResolver} resolving secondary indexes of stored entities.
	 *
	 * @param indexResolver must not be {@literal null}.
	 */
	public void setIndexResolver(IndexResolver indexResolver) {

		Assert.notNull(indexResolver, "IndexResolver must not be null");
		this.indexResolver = indexResolver;
	}

	@Override
	public KeyValueAdapter resolveAdapter(String keyspace) {
		return this;
	}

	@Override
	public Object put(Object id, Object item, String keyspace) {

		if (item instanceof RedisData data) {
			write(data, id, keyspace);
		} else {
			write(writeEnvelope(id, item, keyspace));
		}

		return item;
	}

	@Override
	public boolean contains(Object id, String keyspace) {

		RedisCallback<Boolean> command = connection -> connection.sIsMember(toBytes(keyspace), toBytes(toString(id)));

		return Boolean.TRUE.equals(operations.execute(command));
	}

	@Override
	public @Nullable Object get(Object id, String keyspace) {
		return get(id, keyspace, Object.class);
	}

	@Override
	public <T> @Nullable T get(Object id, String keyspace, Class<T> type) {

		String stringId = toString(id);
		byte[] key = createKey(keyspace, stringId);

		Map<byte[], byte[]> hash = operations
				.execute((RedisCallback<Map<byte[], byte[]>>) connection -> connection.hGetAll(key));

		return CollectionUtils.isEmpty(hash) ? null : read(type, readEnvelope(keyspace, stringId, hash, type));
	}

	@Override
	public @Nullable Object delete(Object id, String keyspace) {
		return delete(id, keyspace, Object.class);
	}

	@Override
	public <T> @Nullable T delete(Object id, String keyspace, Class<T> type) {

		T value = get(id, keyspace, type);

		if (value == null) {
			return null;
		}

		RedisPersistentEntity<?> entity = converter.getMappingContext().getPersistentEntity(ClassUtils.getUserClass(value));
		boolean expiring = entity != null && entity.isExpiring();
		String stringId = toString(id);
		byte[] binId = toBytes(stringId);
		byte[] key = createKey(keyspace, stringId);

		operations.execute((RedisCallback<@Nullable Void>) connection -> {

			connection.del(key);
			connection.sRem(toBytes(keyspace), binId);
			new SecondaryIndexWriter(connection, converter).removeKeyFromIndexes(keyspace, binId);

			if (keepShadowCopy() && expiring) {
				connection.del(ByteUtils.concat(key, BinaryKeyspaceIdentifier.PHANTOM_SUFFIX));
			}

			return null;
		});

		return value;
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
	 */
	public <T> List<T> getAllOf(String keyspace, Class<T> type, long offset, int rows) {

		KeyValueQuery<?> query = new KeyValueQuery<>();
		query.setOffset(offset);
		query.setRows(rows);

		return read(type, findEnvelopes(query, keyspace, type));
	}

	@Override
	@SuppressWarnings("unchecked")
	public <T> List<T> find(KeyValueQuery<?> query, String keyspace, Class<T> type) {

		Comparator<?> sort = sortAccessor.resolve(query);

		if (sort == null) {
			return read(type, findEnvelopes(query, keyspace, type));
		}

		List<T> result = read(type, findEnvelopes(new KeyValueQuery<>(query.getCriteria()), keyspace, type));
		result.sort((Comparator<? super T>) sort);

		return trimPage(result, query.getOffset(), query.getRows());
	}

	@Override
	public void deleteAllOf(String keyspace) {

		operations.execute((RedisCallback<@Nullable Void>) connection -> {

			connection.del(toBytes(keyspace));
			new SecondaryIndexWriter(connection, converter).removeAllIndexes(keyspace);

			return null;
		});
	}

	@Override
	public CloseableIterator<Entry<Object, Object>> entries(String keyspace) {
		throw new UnsupportedOperationException("Not yet implemented");
	}

	@Override
	public long count(String keyspace) {

		Long count = operations.execute((RedisCallback<Long>) connection -> connection.sCard(toBytes(keyspace)));

		return count != null ? count : 0;
	}

	@Override
	@SuppressWarnings("NullAway")
	public long count(KeyValueQuery<?> query, String keyspace) {

		RedisOperationChain criteria = (RedisOperationChain) query.getCriteria();

		if (criteria == null || criteria.isEmpty()) {
			return count(keyspace);
		}

		Class<?> type = getDomainType(keyspace);
		List<byte[]> ids = operations
				.execute((RedisCallback<List<byte[]>>) connection -> findIds(criteria, -1, keyspace, type, true, connection));

		return ids.size();
	}

	/**
	 * Apply the given {@link PartialUpdate} to the stored hash and its secondary indexes. Paths that are removed or
	 * replaced by a collection, map or nested object are cleared before writing the update.
	 *
	 * @param update must not be {@literal null}.
	 */
	@Override
	public void update(PartialUpdate<?> update) {

		RedisPersistentEntity<?> entity = converter.getMappingContext().getRequiredPersistentEntity(update.getTarget());
		String keyspace = entity.getRequiredKeySpace();
		String id = toString(update.getId());
		byte[] key = createKey(keyspace, id);

		Bucket bucket = new Bucket();
		dialect.write(converter.writeUpdate(update), bucket);
		Map<byte[], byte[]> hash = bucket.rawMap();

		Set<IndexedData> indexes = resolveIndexes(entity, update);
		Expiration expiration = getExpiration(entity, update);

		operations.execute((RedisCallback<Void>) connection -> {

			StaleEntries staleEntries = new StaleEntries(keyspace, key, toBytes(id));

			for (PropertyUpdate propertyUpdate : update.getPropertyUpdates()) {

				Object value = propertyUpdate.getValue();

				if (UpdateCommand.DEL.equals(propertyUpdate.getCmd()) || value instanceof Collection || value instanceof Map
						|| (value != null && value.getClass().isArray())
						|| (value != null && !converter.getConversionService().canConvert(value.getClass(), byte[].class))) {
					staleEntries.collect(connection, propertyUpdate.getPropertyPath());
				}
			}

			staleEntries.remove(connection);

			if (!bucket.isEmpty()) {
				connection.hMSet(key, hash);
			}

			if (!expiration.isKeepTtl()) {

				byte[] phantomKey = ByteUtils.concat(key, BinaryKeyspaceIdentifier.PHANTOM_SUFFIX);

				if (expiration.isPersistent()) {

					connection.persist(key);

					if (keepShadowCopy()) {
						connection.del(phantomKey);
					}
				} else {

					long seconds = expiration.getExpirationTimeInSeconds();
					connection.expire(key, seconds);

					if (keepShadowCopy()) {
						connection.hMSet(phantomKey, hash);
						connection.expire(phantomKey, seconds + PHANTOM_KEY_TTL);
					}
				}
			}

			new SecondaryIndexWriter(connection, converter).updateIndexes(toBytes(id), indexes);
			return null;
		});
	}

	@Override
	public @Nullable Object handleExpired(String keyspace, String id) {

		Map<byte[], byte[]> shadowCopy = keepShadowCopy() ? readShadowCopy(createKey(keyspace, id)) : null;

		operations.execute((RedisCallback<Void>) connection -> {

			byte[] binId = toBytes(id);

			connection.sRem(toBytes(keyspace), binId);
			new SecondaryIndexWriter(connection, converter).removeKeyFromIndexes(keyspace, binId);
			return null;
		});

		return CollectionUtils.isEmpty(shadowCopy) ? null
				: readDocument(Object.class, readEnvelope(keyspace, id, shadowCopy, Object.class));
	}

	@Override
	public void clear() {}

	@Override
	public void destroy() throws Exception {}

	@SuppressWarnings("NullAway")
	private void write(RedisHashEnvelope envelope) {

		Bucket bucket = new Bucket();
		RedisDocument document = envelope.getDocument();
		dialect.write(document, bucket);

		write(envelope.getKeyspace(), document.getId(), bucket.rawMap(), envelope.getExpiration(),
				envelope.getIndexedData());
	}

	private void write(RedisData data, Object id, String keyspace) {

		Long ttl = data.getTimeToLive();

		write(data.getKeyspace() != null ? data.getKeyspace() : keyspace,
				data.getId() != null ? data.getId() : toString(id), data.getBucket().rawMap(),
				ttl != null && ttl > 0 ? Expiration.seconds(ttl) : Expiration.persistent(), data.getIndexedData());
	}

	private void write(String keyspace, String id, Map<byte[], byte[]> hash, Expiration expiration,
			Set<IndexedData> indexes) {

		boolean expires = !expiration.isPersistent() && !expiration.isKeepTtl() && expiration.getExpirationTime() > 0;

		operations.execute((RedisCallback<Object>) connection -> {

			byte[] key = toBytes(id);
			byte[] objectKey = createKey(keyspace, id);

			boolean isNew = connection.del(objectKey) == 0;

			connection.hMSet(objectKey, hash);

			if (isNew) {
				connection.sAdd(toBytes(keyspace), key);
			}

			long seconds = expiration.getExpirationTimeInSeconds();

			if (expires) {
				connection.expire(objectKey, seconds);
			}

			if (keepShadowCopy()) {

				byte[] phantomKey = ByteUtils.concat(objectKey, BinaryKeyspaceIdentifier.PHANTOM_SUFFIX);

				if (expires) {
					connection.del(phantomKey);
					connection.hMSet(phantomKey, hash);
					connection.expire(phantomKey, seconds + PHANTOM_KEY_TTL);
				} else if (!isNew) {
					connection.del(phantomKey);
				}
			}

			SecondaryIndexWriter indexWriter = new SecondaryIndexWriter(connection, converter);

			if (isNew) {
				indexWriter.createIndexes(key, indexes);
			} else {
				indexWriter.deleteAndUpdateIndexes(key, indexes);
			}

			return null;
		});
	}

	private boolean keepShadowCopy() {
		return shadowCopyEnabled.isEnabled();
	}

	private RedisHashEnvelope writeEnvelope(Object id, Object item, String keyspace) {

		RedisHashEnvelope envelope = new RedisHashEnvelope();
		RedisDocument document = envelope.getDocument();
		converter.writeDocument(item, document);

		RedisPersistentEntity<?> entity = item instanceof Collection ? null
				: converter.getMappingContext().getPersistentEntity(item.getClass());

		document.setId(getId(entity, item, id));
		envelope.setKeyspace(entity != null ? entity.getRequiredKeySpace() : keyspace);
		envelope.setExpiration(getExpiration(entity, item));

		if (entity != null) {
			envelope.addIndexedData(indexResolver.resolveIndexesFor(entity.getTypeInformation(), item));
		}

		return envelope;
	}

	private String getId(@Nullable RedisPersistentEntity<?> entity, Object item, Object fallback) {

		Object identifier = entity != null ? entity.getIdentifierAccessor(item).getIdentifier() : null;

		return toString(identifier != null ? identifier : fallback);
	}

	private static Expiration getExpiration(@Nullable RedisPersistentEntity<?> entity, Object item) {

		Long ttl = entity != null ? entity.getTimeToLiveAccessor().getTimeToLive(item) : null;

		return ttl != null && ttl > 0 ? Expiration.seconds(ttl) : Expiration.persistent();
	}

	private Expiration getExpiration(RedisPersistentEntity<?> entity, PartialUpdate<?> update) {

		if (!update.isRefreshTtl()) {
			return Expiration.keepTtl();
		}

		Long ttl = update.getPropertyUpdates().isEmpty() ? null : entity.getTimeToLiveAccessor().getTimeToLive(update);

		if (ttl != null && ttl > 0) {
			return Expiration.seconds(ttl);
		}

		Object value = update.getValue();

		return value == null ? Expiration.persistent() : getExpiration(getValueEntity(value), value);
	}

	private Set<IndexedData> resolveIndexes(RedisPersistentEntity<?> entity, PartialUpdate<?> update) {

		Set<IndexedData> indexes = new LinkedHashSet<>();
		Object value = update.getValue();
		RedisPersistentEntity<?> valueEntity = value != null ? getValueEntity(value) : null;

		if (valueEntity != null) {
			indexes.addAll(indexResolver.resolveIndexesFor(valueEntity.getTypeInformation(), value));
		}

		String keyspace = entity.getRequiredKeySpace();

		for (PropertyUpdate propertyUpdate : update.getPropertyUpdates()) {

			String path = propertyUpdate.getPropertyPath();
			RedisPersistentProperty property = getPropertyForPath(path, update.getTarget());

			if (!UpdateCommand.SET.equals(propertyUpdate.getCmd()) || property == null || property.isAssociation()
					|| (property.isCollectionLike() && !property.getType().equals(byte[].class)) || property.isMap()) {
				continue;
			}

			Set<IndexedData> data = indexResolver.resolveIndexesFor(keyspace, path, property.getTypeInformation(),
					propertyUpdate.getValue());

			if (data.isEmpty()) {
				data = indexResolver.resolveIndexesFor(keyspace, path, property.getOwner().getTypeInformation(),
						propertyUpdate.getValue());
			}

			indexes.addAll(data);
		}

		return indexes;
	}

	private @Nullable RedisPersistentEntity<?> getValueEntity(Object value) {
		return value instanceof Collection ? null : converter.getMappingContext().getPersistentEntity(value.getClass());
	}

	private @Nullable RedisPersistentProperty getPropertyForPath(String path, Class<?> type) {

		try {
			return converter.getMappingContext().getPersistentPropertyPath(path, type).getLeafProperty();
		} catch (Exception ignore) {
			return null;
		}
	}

	@SuppressWarnings("NullAway")
	private List<RedisEnvelope> findEnvelopes(KeyValueQuery<?> query, String keyspace, Class<?> type) {

		RedisOperationChain criteria = (RedisOperationChain) query.getCriteria();

		List<byte[]> ids = operations.execute((RedisCallback<List<byte[]>>) connection -> {

			if (criteria == null || criteria.isEmpty()) {
				return new ArrayList<>(connection.sMembers(toBytes(keyspace)));
			}

			int limit = query.getRows() > 0
					? (int) Math.min(Integer.MAX_VALUE, Math.max(0, query.getOffset()) + query.getRows())
					: query.getRows();

			return findIds(criteria, limit, keyspace, type, false, connection);
		});

		return readEnvelopes(keyspace, trimPage(ids, query.getOffset(), query.getRows()), type);
	}

	@SuppressWarnings("NullAway")
	private List<RedisEnvelope> readEnvelopes(String keyspace, List<byte[]> ids, Class<?> type) {

		if (ids.isEmpty()) {
			return Collections.emptyList();
		}

		byte[] prefix = toBytes(keyspace + ":");
		List<byte[]> keys = new ArrayList<>(ids.size());
		ids.forEach(id -> keys.add(ByteUtils.concat(prefix, id)));

		List<Map<byte[], byte[]>> hashes = operations.execute((RedisCallback<List<Map<byte[], byte[]>>>) connection -> {

			List<Map<byte[], byte[]>> result = new ArrayList<>(keys.size());
			keys.forEach(key -> result.add(connection.hGetAll(key)));
			return result;
		});

		List<RedisEnvelope> result = new ArrayList<>(hashes.size());

		for (int i = 0; i < ids.size(); i++) {

			Map<byte[], byte[]> hash = hashes.get(i);

			if (!CollectionUtils.isEmpty(hash)) {
				result.add(readEnvelope(keyspace, toString(ids.get(i)), hash, type));
			}
		}

		return result;
	}

	private RedisEnvelope readEnvelope(String keyspace, String id, Map<byte[], byte[]> hash, Class<?> type) {

		RedisDocument document = dialect.read(type, Bucket.newBucketFromRawMap(hash));
		RedisEnvelope envelope = new RedisEnvelope(document);

		envelope.setKeyspace(keyspace);
		document.setId(id);

		return envelope;
	}

	private @Nullable Map<byte[], byte[]> readShadowCopy(byte[] key) {

		byte[] phantomKey = ByteUtils.concat(key, BinaryKeyspaceIdentifier.PHANTOM_SUFFIX);

		return operations.execute((RedisCallback<Map<byte[], byte[]>>) connection -> {

			Map<byte[], byte[]> phantomValue = connection.hGetAll(phantomKey);

			if (!CollectionUtils.isEmpty(phantomValue)) {
				connection.del(phantomKey);
			}

			return phantomValue;
		});
	}

	private <T> List<T> read(Class<T> type, List<RedisEnvelope> envelopes) {

		List<T> result = new ArrayList<>(envelopes.size());

		for (RedisEnvelope envelope : envelopes) {
			result.add(read(type, envelope));
		}

		return result;
	}

	private <T> T read(Class<T> type, RedisEnvelope envelope) {
		return readBackTimeToLiveIfSet(envelope, readDocument(type, envelope));
	}

	/**
	 * Read the envelope document and apply the envelope identifier if the materialized entity does not carry one.
	 */
	private <T> T readDocument(Class<T> type, RedisEnvelope envelope) {

		RedisDocument document = envelope.getDocument();
		T bean = converter.readDocument(type, document);
		String id = document.getId();

		if (bean == null || id == null) {
			return bean;
		}

		RedisPersistentEntity<?> entity = converter.getMappingContext().getPersistentEntity(bean.getClass());

		if (entity == null || !entity.hasIdProperty()) {
			return bean;
		}

		PersistentPropertyAccessor<T> accessor = new ConvertingPropertyAccessor<>(entity.getPropertyAccessor(bean),
				converter.getConversionService());
		RedisPersistentProperty idProperty = entity.getRequiredIdProperty();

		if (accessor.getProperty(idProperty) == null) {
			accessor.setProperty(idProperty, id);
		}

		return accessor.getBean();
	}

	@SuppressWarnings("NullAway")
	private <T> T readBackTimeToLiveIfSet(RedisEnvelope envelope, T target) {

		RedisDocument document = envelope.getDocument();
		if (target == null || envelope.getKeyspace() == null || document.getId() == null) {
			return target;
		}

		RedisPersistentEntity<?> entity = converter.getMappingContext().getPersistentEntity(target.getClass());

		if (entity == null || !entity.hasExplicitTimeToLiveProperty()) {
			return target;
		}

		RedisPersistentProperty ttlProperty = entity.getExplicitTimeToLiveProperty();

		if (ttlProperty == null) {
			return target;
		}

		TimeUnit unit = ttlProperty.findAnnotation(TimeToLive.class).unit();
		byte[] key = createKey(envelope.getKeyspace(), document.getId());

		Long timeout = operations.execute((RedisCallback<Long>) connection -> {

			if (TimeUnit.SECONDS.equals(unit)) {
				return connection.ttl(key);
			}

			return connection.pTtl(key, unit);
		});

		if (timeout != null || !ttlProperty.getType().isPrimitive()) {

			PersistentPropertyAccessor<T> propertyAccessor = entity.getPropertyAccessor(target);

			propertyAccessor.setProperty(ttlProperty,
					converter.getConversionService().convert(timeout, ttlProperty.getType()));

			return propertyAccessor.getBean();
		}

		return target;
	}

	private @Nullable Class<?> getDomainType(String keyspace) {

		for (RedisPersistentEntity<?> entity : converter.getMappingContext().getPersistentEntities()) {
			if (keyspace.equals(entity.getKeySpace())) {
				return entity.getType();
			}
		}

		return null;
	}

	/**
	 * Select identifiers matching the given criteria. All {@code sismember} criteria must match, any {@code orSismember}
	 * criteria and the {@code near} criterion add further identifiers.
	 */
	@SuppressWarnings("NullAway")
	private List<byte[]> findIds(RedisOperationChain criteria, int limit, String keyspace, @Nullable Class<?> domainType,
			boolean existingOnly, RedisConnection connection) {

		Set<ByteArrayWrapper> ids = new LinkedHashSet<>();

		if (!criteria.getSismember().isEmpty()) {

			KeySelector keySelector = KeySelector.of(converter, criteria.getSismember(), domainType);
			Set<ByteArrayWrapper> selected = wrap(keySelector.keys());
			Set<ByteArrayWrapper> matches = keySelector.setValueLookup().isEmpty()
					? (existingOnly ? existing(keyspace, selected, connection) : selected)
					: wrap(connection.sInter(keys(keyspace + ":", keySelector.setValueLookup())));

			if (selected.size() > 1) {
				matches.clear();
			} else if (!selected.isEmpty()) {
				matches.retainAll(selected);
			}

			ids.addAll(matches);
		}

		KeySelector keySelector = KeySelector.of(converter, criteria.getOrSismember(), domainType);

		if (!keySelector.setValueLookup().isEmpty()) {
			ids.addAll(wrap(connection.sUnion(keys(keyspace + ":", keySelector.setValueLookup()))));
		}

		Set<ByteArrayWrapper> selected = wrap(keySelector.keys());
		ids.addAll(existingOnly ? existing(keyspace, selected, connection) : selected);

		if (criteria.getNear() != null) {

			GeoRadiusCommandArgs args = GeoRadiusCommandArgs.newGeoRadiusArgs();

			if (limit > 0) {
				args = args.limit(limit);
			}

			GeoResults<GeoLocation<byte[]>> results = connection.geoRadius(geoKey(keyspace + ":", criteria.getNear()),
					new Circle(criteria.getNear().getPoint(), criteria.getNear().getDistance()), args);

			for (GeoResult<GeoLocation<byte[]>> result : results) {
				ids.add(new ByteArrayWrapper(result.getContent().getName()));
			}
		}

		List<byte[]> result = new ArrayList<>(ids.size());
		ids.forEach(id -> result.add(id.getArray()));

		return result;
	}

	private Set<ByteArrayWrapper> existing(String keyspace, Set<ByteArrayWrapper> ids, RedisConnection connection) {

		byte[] binKeyspace = toBytes(keyspace);
		Set<ByteArrayWrapper> result = new LinkedHashSet<>(ids.size());

		for (ByteArrayWrapper id : ids) {
			if (Boolean.TRUE.equals(connection.sIsMember(binKeyspace, id.getArray()))) {
				result.add(id);
			}
		}

		return result;
	}

	private static Set<ByteArrayWrapper> wrap(@Nullable Collection<byte[]> source) {

		Set<ByteArrayWrapper> result = new LinkedHashSet<>();

		if (source != null) {
			source.forEach(it -> result.add(new ByteArrayWrapper(it)));
		}

		return result;
	}

	private static <E> List<E> trimPage(List<E> elements, long offset, int rows) {

		if (elements.isEmpty() || elements.size() < offset) {
			return Collections.emptyList();
		}

		if (rows > 0) {

			// Clamp in long arithmetic, as offset + rows can exceed Integer.MAX_VALUE.
			// Both downcasts stay in int range: 'from' because the check above rejected
			// offset > elements.size(), 'to' because it is capped at elements.size().
			long from = Math.max(0, offset);
			int to = (int) Math.min(from + rows, elements.size());

			return elements.subList((int) from, to);
		}

		return elements;
	}

	private byte[][] keys(String prefix, Collection<PathAndValue> source) {

		byte[][] keys = new byte[source.size()][];
		int i = 0;

		for (PathAndValue pathAndValue : source) {

			byte[] convertedValue = toBytes(pathAndValue.getFirstValue());
			byte[] fullPath = toBytes(prefix + pathAndValue.getPath() + ":");

			keys[i] = ByteUtils.concat(fullPath, convertedValue);
			i++;
		}

		return keys;
	}

	private byte[] geoKey(String prefix, NearPath source) {
		return toBytes(prefix + GeoIndexedPropertyValue.geoIndexName(source.getPath()));
	}

	private byte[] createKey(String keyspace, String id) {
		return toBytes(keyspace + ":" + id);
	}

	@SuppressWarnings("NullAway")
	private byte[] toBytes(@Nullable Object source) {
		return source instanceof byte[] bytes ? bytes : converter.getConversionService().convert(source, byte[].class);
	}

	@SuppressWarnings("NullAway")
	private String toString(Object value) {
		return value instanceof String stringValue ? stringValue
				: converter.getConversionService().convert(value, String.class);
	}

	/**
	 * Hash fields and secondary index entries of property paths that are about to be removed or replaced.
	 */
	private class StaleEntries {

		private final String keyspace;
		private final byte[] key;
		private final byte[] id;

		private final List<byte[]> fields = new ArrayList<>();
		private final List<byte[]> indexes = new ArrayList<>();
		private final List<byte[]> geoIndexes = new ArrayList<>();

		StaleEntries(String keyspace, byte[] key, byte[] id) {

			this.keyspace = keyspace;
			this.key = key;
			this.id = id;
		}

		void collect(RedisConnection connection, String path) {

			fields.add(toBytes(path));

			byte[] value = connection.hGet(key, toBytes(path));

			if (value != null && value.length > 0) {
				collectIndex(connection, toBytes(path), value);
				return;
			}

			for (byte[] field : connection.hKeys(key)) {

				// TODO Is this check needed? what fails if this was gone?
				if (dialect.belongsTo(RedisHashStore.this.toString(field), path)) {

					fields.add(field);
					byte[] fieldValue = connection.hGet(key, field);

					if (fieldValue != null) {
						collectIndex(connection, field, fieldValue);
					}
				}
			}

			byte[] geoIndex = toBytes(keyspace + ":" + GeoIndexedPropertyValue.geoIndexName(path));

			if (connection.zRank(geoIndex, id) != null) {
				geoIndexes.add(geoIndex);
			}
		}

		private void collectIndex(RedisConnection connection, byte[] field, byte[] value) {

			byte[] index = ByteUtils.concatAll(toBytes(keyspace + ":"), field, toBytes(":"), value);

			if (Boolean.TRUE.equals(connection.exists(index))) {
				indexes.add(index);
			}
		}

		void remove(RedisConnection connection) {

			if (!fields.isEmpty()) {
				connection.hDel(key, fields.toArray(new byte[0][]));
			}

			indexes.forEach(index -> connection.sRem(index, id));
			geoIndexes.forEach(index -> connection.zRem(index, id));
		}

	}

	/**
	 * Splits criteria into identifiers given directly by the id property and criteria requiring an index lookup.
	 */
	private record KeySelector(Collection<byte[]> keys, Set<PathAndValue> setValueLookup) {

		@SuppressWarnings("NullAway")
		static KeySelector of(RedisConverter converter, Set<PathAndValue> pathAndValues, @Nullable Class<?> domainType) {

			Set<byte[]> keys = new LinkedHashSet<>();
			Set<PathAndValue> remainder = new LinkedHashSet<>();

			for (PathAndValue pathAndValue : pathAndValues) {

				if (domainType == null) {
					remainder.add(pathAndValue);
					continue;
				}

				PersistentPropertyPath<RedisPersistentProperty> path = converter.getMappingContext()
						.getPersistentPropertyPath(pathAndValue.getPath(), domainType);

				if (path.getLeafProperty().isIdProperty()) {
					keys.add(converter.getConversionService().convert(pathAndValue.getFirstValue(), byte[].class));
				} else {
					remainder.add(pathAndValue);
				}
			}

			return new KeySelector(keys, remainder);
		}

	}

	/**
	 * Storage-agnostic envelope around a {@link RedisDocument} carrying the metadata required to store it: keyspace,
	 * identifier, {@link Expiration} and secondary indexes. Type information is part of the document itself.
	 *
	 * @author Mark Paluch
	 * @since 4.3
	 */
	static class RedisHashEnvelope extends RedisEnvelope {

		private final Set<IndexedData> indexedData = new LinkedHashSet<>();

		/**
		 * Create a new {@code RedisEnvelope} with an empty {@link RedisDocument}.
		 */
		public RedisHashEnvelope() {
			this(RedisDocument.create());
		}

		/**
		 * Create a new {@code RedisEnvelope} for the given {@link RedisDocument}.
		 *
		 * @param document the document, must not be {@literal null}.
		 */
		public RedisHashEnvelope(RedisDocument document) {
			super(document);
		}

		/**
		 * @param indexes must not be {@literal null}.
		 */
		public void addIndexedData(Collection<IndexedData> indexes) {

			Assert.notNull(indexes, "IndexedData to add must not be null");
			this.indexedData.addAll(indexes);
		}

		/**
		 * @return never {@literal null}.
		 */
		public Set<IndexedData> getIndexedData() {
			return Collections.unmodifiableSet(indexedData);
		}

	}

	/**
	 * @author Mark Paluch
	 */
	static interface ShadowCopyEnabled {

		boolean isEnabled();
	}
}
