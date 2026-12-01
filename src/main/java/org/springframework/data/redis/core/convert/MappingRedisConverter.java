/*
 * Copyright 2015-present the original author or authors.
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
package org.springframework.data.redis.core.convert;

import java.lang.reflect.Array;
import java.util.*;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.core.CollectionFactory;
import org.springframework.core.convert.ConversionService;
import org.springframework.core.convert.ConverterNotFoundException;
import org.springframework.core.convert.support.DefaultConversionService;
import org.springframework.core.convert.support.GenericConversionService;
import org.springframework.data.convert.CustomConversions;
import org.springframework.data.core.TypeInformation;
import org.springframework.data.mapping.AssociationHandler;
import org.springframework.data.mapping.InstanceCreatorMetadata;
import org.springframework.data.mapping.MappingException;
import org.springframework.data.mapping.PersistentPropertyAccessor;
import org.springframework.data.mapping.PropertyHandler;
import org.springframework.data.mapping.model.ConvertingPropertyAccessor;
import org.springframework.data.mapping.model.EntityInstantiator;
import org.springframework.data.mapping.model.EntityInstantiators;
import org.springframework.data.mapping.model.PersistentEntityParameterValueProvider;
import org.springframework.data.mapping.model.PropertyValueProvider;
import org.springframework.data.redis.core.PartialUpdate;
import org.springframework.data.redis.core.PartialUpdate.PropertyUpdate;
import org.springframework.data.redis.core.PartialUpdate.UpdateCommand;
import org.springframework.data.redis.core.index.Indexed;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.core.mapping.RedisPersistentEntity;
import org.springframework.data.redis.core.mapping.RedisPersistentProperty;
import org.springframework.data.redis.util.ByteUtils;
import org.springframework.data.util.ProxyUtils;
import org.springframework.util.Assert;
import org.springframework.util.ClassUtils;
import org.springframework.util.CollectionUtils;

/**
 * {@link RedisConverter} implementation creating flat binary map structure out of a given domain type. Considers
 * {@link Indexed} annotation for enabling helper structures for finder operations. <br />
 * <br />
 * <strong>NOTE</strong> {@link MappingRedisConverter} is an {@link InitializingBean} and requires
 * {@link MappingRedisConverter#afterPropertiesSet()} to be called.
 *
 * <pre>
 * <code>
 * &#64;RedisHash("persons")
 * class Person {
 *
 *   &#64;Id String id;
 *   String firstname;
 *
 *   List&lt;String&gt; nicknames;
 *   List&lt;Person&gt; coworkers;
 *
 *   Address address;
 *   &#64;Reference Country nationality;
 * }
 * </code>
 * </pre>
 *
 * The above is represented as:
 *
 * <pre>
 * <code>
 * _class=org.example.Person
 * id=1
 * firstname=rand
 * lastname=al'thor
 * coworkers.[0].firstname=mat
 * coworkers.[0].nicknames.[0]=prince of the ravens
 * coworkers.[1].firstname=perrin
 * coworkers.[1].address.city=two rivers
 * nationality=nationality:andora
 * </code>
 * </pre>
 *
 * @author Christoph Strobl
 * @author Greg Turnquist
 * @author Mark Paluch
 * @author Golam Mazid Sajib
 * @author Leehyoungwoo
 * @since 1.7
 */
public class MappingRedisConverter implements RedisConverter, InitializingBean {

	private static final String INVALID_TYPE_ASSIGNMENT = "Value of type %s cannot be assigned to property %s of type %s";

	private final RedisMappingContext mappingContext;
	private final GenericConversionService conversionService;
	private final EntityInstantiators entityInstantiators;
	private final RedisDocumentTypeMapper documentTypeMapper;
	private final Comparator<String> listKeyComparator = Comparator.nullsFirst(NaturalOrderingKeyComparator.INSTANCE);
	private final SimpleRedisHashDialect hashDialect;

	private IndexResolver indexResolver;
	private @Nullable ReferenceResolver referenceResolver;
	private CustomConversions customConversions;

	/**
	 * Creates new {@link MappingRedisConverter}.
	 *
	 * @param context can be {@literal null}.
	 * @since 2.4
	 */
	public MappingRedisConverter(RedisMappingContext context) {
		this(context, null, null, null);
	}

	/**
	 * Creates new {@link MappingRedisConverter} and defaults {@link RedisMappingContext} when {@literal null}.
	 *
	 * @param mappingContext can be {@literal null}.
	 * @param indexResolver can be {@literal null}.
	 * @param referenceResolver can be not be {@literal null}.
	 */
	public MappingRedisConverter(@Nullable RedisMappingContext mappingContext, @Nullable IndexResolver indexResolver,
			@Nullable ReferenceResolver referenceResolver) {
		this(mappingContext, indexResolver, referenceResolver, null);
	}

	/**
	 * Creates new {@link MappingRedisConverter} and defaults {@link RedisMappingContext} when {@literal null}.
	 *
	 * @param mappingContext can be {@literal null}.
	 * @param indexResolver can be {@literal null}.
	 * @param referenceResolver can be {@literal null}.
	 * @param typeMapper can be {@literal null}.
	 * @since 2.1
	 */
	public MappingRedisConverter(@Nullable RedisMappingContext mappingContext, @Nullable IndexResolver indexResolver,
			@Nullable ReferenceResolver referenceResolver, @Nullable RedisTypeMapper typeMapper) {

		this.mappingContext = mappingContext != null ? mappingContext : new RedisMappingContext();

		this.entityInstantiators = new EntityInstantiators();
		this.conversionService = new DefaultConversionService();
		this.customConversions = new RedisCustomConversions();
		this.documentTypeMapper = typeMapper != null ? new RedisTypeMapperAdapter(typeMapper)
				: new DefaultRedisDocumentTypeMapper(DefaultRedisDocumentTypeMapper.DEFAULT_TYPE_KEY, this.mappingContext);

		this.indexResolver = indexResolver != null ? indexResolver : new PathIndexResolver(this.mappingContext);
		this.referenceResolver = referenceResolver;
		this.hashDialect = new SimpleRedisHashDialect(this.mappingContext, this.conversionService, this.documentTypeMapper,
				this.customConversions);
	}

	@Override
	public CustomConversions getCustomConversions() {
		return customConversions;
	}

	@Override
	public RedisDocumentTypeMapper getTypeMapper() {
		return documentTypeMapper;
	}

	// TODO: Candidate for removal, we should move HashDialects out of the converter.
	@Override
	@SuppressWarnings("NullAway")
	public <R> R read(Class<R> type, RedisData source) {

		R result = readDocument(type, hashDialect.read(type, source.getBucket()));

		if (result == null || source.getId() == null
				|| !customConversions.hasCustomReadTarget(Map.class, result.getClass())) {
			return result;
		}

		RedisPersistentEntity<?> entity = mappingContext.getPersistentEntity(result.getClass());

		if (entity == null || !entity.hasIdProperty()) {
			return result;
		}

		PersistentPropertyAccessor<R> accessor = new ConvertingPropertyAccessor<>(entity.getPropertyAccessor(result),
				conversionService);
		accessor.setProperty(entity.getRequiredIdProperty(), source.getId());

		return accessor.getBean();
	}

	@Override
	public void write(@Nullable Object source, RedisData sink) {

		if (source instanceof PartialUpdate<?> update) {
			writeUpdate(update, sink);
			return;
		}

		RedisDocument document = RedisDocument.create();
		writeDocument(source, document);
		hashDialect.write(document, sink.getBucket());
		writeEnvelope(source, sink);
	}

	private void writeUpdate(PartialUpdate<?> update, RedisData sink) {

		writeEnvelope(update.getValue(), sink);
		hashDialect.write(writeUpdate(update), sink.getBucket());

		RedisPersistentEntity<?> entity = mappingContext.getRequiredPersistentEntity(update.getTarget());

		if (update.isRefreshTtl() && !update.getPropertyUpdates().isEmpty()) {

			Long ttl = entity.getTimeToLiveAccessor().getTimeToLive(update);
			if (ttl != null && ttl > 0) {
				sink.setTimeToLive(ttl);
			}
		}

		for (PropertyUpdate propertyUpdate : update.getPropertyUpdates()) {

			if (UpdateCommand.SET.equals(propertyUpdate.getCmd())) {
				writeIndexes(entity.getRequiredKeySpace(), update.getTarget(), propertyUpdate, sink);
			}
		}
	}

	private void writeIndexes(String keyspace, Class<?> target, PropertyUpdate propertyUpdate, RedisData sink) {

		String path = propertyUpdate.getPropertyPath();
		RedisPersistentProperty property = getPropertyForPath(path, target);

		if (property == null || property.isAssociation() || (property.isCollectionLike() && !isByteArray(property))
				|| property.isMap()) {
			return;
		}

		Set<IndexedData> data = indexResolver.resolveIndexesFor(keyspace, path, property.getTypeInformation(),
				propertyUpdate.getValue());

		if (data.isEmpty()) {
			data = indexResolver.resolveIndexesFor(keyspace, path, property.getOwner().getTypeInformation(),
					propertyUpdate.getValue());
		}

		sink.addIndexedData(data);
	}

	/**
	 * Write keyspace, identifier, time to live and indexes of the given {@code source} entity to {@link RedisData}.
	 */
	@SuppressWarnings("NullAway")
	void writeEnvelope(@Nullable Object source, RedisData sink) {

		if (source == null || source instanceof Collection) {
			return;
		}

		RedisPersistentEntity<?> entity = mappingContext.getPersistentEntity(source.getClass());

		if (entity == null) {
			return;
		}

		sink.setKeyspace(entity.getRequiredKeySpace());

		Object identifier = entity.getIdentifierAccessor(source).getIdentifier();

		if (identifier != null) {
			sink.setId(conversionService.convert(identifier, String.class));
		}

		Long ttl = entity.getTimeToLiveAccessor().getTimeToLive(source);
		if (ttl != null && ttl > 0) {
			sink.setTimeToLive(ttl);
		}

		for (IndexedData indexedData : indexResolver.resolveIndexesFor(entity.getTypeInformation(), source)) {
			sink.addIndexedData(indexedData);
		}
	}

	static Class<?> getCollectionTargetType(Collection<?> collection) {

		if (collection instanceof List) {
			return List.class;
		}

		if (collection instanceof Set) {
			return collection instanceof EnumSet<?> ? EnumSet.class : Set.class;
		}

		return Collection.class;
	}



	@SuppressWarnings("NullAway")
	private @Nullable String mapMapKey(Object key) {

		if (conversionService.canConvert(key.getClass(), byte[].class)) {
			return new String(conversionService.convert(key, byte[].class));
		}

		return conversionService.convert(key, String.class);
	}

	/**
	 * Read the given {@link RedisDocument} into an object of the given {@code type}. The document does not carry
	 * identifier and time to live. These are only materialized if present as document values.
	 *
	 * @param type the type to read, must not be {@literal null}.
	 * @param source the document to read from, must not be {@literal null}.
	 * @return the materialized object.
	 * @since 4.3
	 */
	@SuppressWarnings({ "unchecked", "NullAway" })
	public <R> R readDocument(Class<R> type, RedisDocument source) {

		TypeInformation<?> readType = documentTypeMapper.readType(source, TypeInformation.of(type));

		if (readType.isCollectionLike()) {

			List<String> keys = new ArrayList<>(source.keySet());
			keys.removeIf(documentTypeMapper::isTypeKey);
			keys.sort(listKeyComparator);

			List<Object> values = new ArrayList<>(keys.size());
			keys.forEach(key -> values.add(source.get(key)));

			return (R) readCollectionOrArray(readType.getType(), Object.class, values);
		}

		return doReadInternal(type, source);
	}



	@SuppressWarnings({ "unchecked", "NullAway" })
	private <R> R doReadInternal(Class<R> type, RedisDocument source) {

		TypeInformation<?> readType = documentTypeMapper.readType(source, TypeInformation.of(type));

		if (customConversions.hasCustomReadTarget(Map.class, readType.getType())) {

			Map<String, byte[]> partial = new HashMap<>();
			source.forEach((key, value) -> {
				if (!documentTypeMapper.isTypeKey(key)) {
					partial.put(key, toBytes(value));
				}
			});

			return (R) conversionService.convert(partial, readType.getType());
		}

		if (conversionService.canConvert(byte[].class, readType.getType())) {
			return (R) fromDocumentValue(source.get("_raw"), readType.getType());
		}

		RedisPersistentEntity<?> entity = mappingContext.getRequiredPersistentEntity(readType);
		EntityInstantiator instantiator = entityInstantiators.getInstantiatorFor(entity);

		Object instance = instantiator.createInstance((RedisPersistentEntity<RedisPersistentProperty>) entity,
				new PersistentEntityParameterValueProvider<>(entity,
						new DocumentParameterValueProvider(source, conversionService), this.conversionService));

		PersistentPropertyAccessor<Object> accessor = entity.getPropertyAccessor(instance);

		entity.doWithProperties((PropertyHandler<RedisPersistentProperty>) persistentProperty -> {

			InstanceCreatorMetadata<RedisPersistentProperty> creator = entity.getInstanceCreatorMetadata();

			if (creator != null && creator.isCreatorParameter(persistentProperty)) {
				return;
			}

			Object targetValue = readProperty(source, persistentProperty);

			if (targetValue != null) {
				accessor.setProperty(persistentProperty, targetValue);
			}
		});

		readAssociation(source, entity, accessor);

		return (R) accessor.getBean();
	}

	@SuppressWarnings({ "unchecked", "NullAway" })
	private @Nullable Object readProperty(RedisDocument source, RedisPersistentProperty persistentProperty) {

		Object value = source.get(persistentProperty.getName());

		if (value == null) {
			return null;
		}

		TypeInformation<?> typeInformation = documentTypeMapper.readType(source, persistentProperty.getTypeInformation());

		if (typeInformation.isMap() && value instanceof Map<?, ?> map) {

			Class<?> mapValueType = null;

			if (typeInformation.getMapValueType() != null) {
				mapValueType = typeInformation.getMapValueType().getType();
			}

			if (mapValueType == null && persistentProperty.isMap()) {
				mapValueType = persistentProperty.getMapValueType();
			}

			if (mapValueType == null) {
				throw new IllegalArgumentException("Unable to retrieve MapValueType");
			}

			if (conversionService.canConvert(byte[].class, mapValueType)) {
				return readMapOfSimpleTypes(typeInformation.getType(), typeInformation.getRequiredComponentType().getType(),
						mapValueType, (Map<String, Object>) map);
			}

			return readMapOfComplexTypes(typeInformation.getType(), typeInformation.getRequiredComponentType().getType(),
					mapValueType, (Map<String, Object>) map);
		}

		if (typeInformation.isCollectionLike() && value instanceof List<?> list) {
			return readCollectionOrArray(typeInformation.getType(), typeInformation.getRequiredComponentType().getType(),
					list);
		}

		if (value instanceof RedisDocument document) {
			return readInternal(typeInformation.getType(), document);
		}

		if (value instanceof AliasedValue v
				&& customConversions.hasCustomReadTarget(byte[].class, persistentProperty.getType())) {
			return fromDocumentValue(v.value(), persistentProperty.getType());
		}

		return fromDocumentValue(value, persistentProperty.getType());
	}

	@SuppressWarnings("NullAway")
	private void readAssociation(RedisDocument source, RedisPersistentEntity<?> entity,
			PersistentPropertyAccessor<?> accessor) {

		entity.doWithAssociations((AssociationHandler<RedisPersistentProperty>) association -> {

			Object value = source.get(association.getInverse().getName());

			if (value == null && !association.getInverse().isCollectionLike()) {
				return;
			}

			if (association.getInverse().isCollectionLike()) {

				List<?> references = value == null ? List.of() : value instanceof List<?> list ? list : List.of(value);
				Collection<Object> target = CollectionFactory.createCollection(association.getInverse().getType(),
						association.getInverse().getComponentType(), references.size());

				for (Object reference : references) {

					Object resolved = resolveReference(association.getInverse(), reference);

					if (resolved != null) {
						target.add(resolved);
					}
				}

				accessor.setProperty(association.getInverse(), target);
			} else {

				Object resolved = resolveReference(association.getInverse(), value);

				if (resolved != null) {
					accessor.setProperty(association.getInverse(), resolved);
				}
			}
		});
	}

	private @Nullable Object resolveReference(RedisPersistentProperty property, Object reference) {

		String referenceKey = fromDocumentValue(reference, String.class);

		if (!KeyspaceIdentifier.isValid(referenceKey)) {
			return null;
		}

		KeyspaceIdentifier identifier = KeyspaceIdentifier.of(referenceKey);
		Map<byte[], byte[]> rawHash = getRequiredReferenceResolver().resolveReference(identifier.getId(),
				identifier.getKeyspace());

		return CollectionUtils.isEmpty(rawHash) ? null : read(property.getActualType(), new RedisData(rawHash));
	}

	private ReferenceResolver getRequiredReferenceResolver() {

		Assert.notNull(referenceResolver, "ReferenceResolver must not be null");
		return referenceResolver;
	}

	/**
	 * Write the given {@code source} object into the given {@link RedisDocument}. Identifier, time to live and indexes
	 * are not written to the document.
	 *
	 * @param source the object to write, can be {@literal null}.
	 * @param sink the document to write to, must not be {@literal null}.
	 * @since 4.3
	 */
	public void writeDocument(@Nullable Object source, RedisDocument sink) {

		if (source == null) {
			return;
		}

		Assert.isTrue(!(source instanceof PartialUpdate), "PartialUpdate is not supported");

		if (source instanceof Collection<?> collection) {

			documentTypeMapper.writeType(getCollectionTargetType(collection), sink);

			List<Object> values = new ArrayList<>(collection.size());
			writeCollection("", collection, TypeInformation.OBJECT, values);

			for (int i = 0; i < values.size(); i++) {
				sink.put("[" + i + "]", values.get(i));
			}
			return;
		}

		RedisPersistentEntity<?> entity = mappingContext.getPersistentEntity(source.getClass());

		if (!customConversions.hasCustomWriteTarget(source.getClass())) {
			documentTypeMapper.writeType(ClassUtils.getUserClass(source), sink);
		}

		if (entity == null) {

			documentTypeMapper.writeType(ClassUtils.getUserClass(source), sink);
			sink.put("_raw", toStoreValue(source));
			return;
		}

		writeInternal("", source, entity.getTypeInformation(), sink);
	}

	/**
	 * Map the given {@link PartialUpdate} to a {@link PartialUpdate} holding {@link RedisDocument} values. Identifier,
	 * value object and {@link PartialUpdate#isRefreshTtl()} are retained. The fields of the value object are mapped to
	 * leading {@code SET} updates of their leaf paths without top-level type hint, followed by the given updates with
	 * values converted according to the property type at their path.
	 *
	 * @param update the update to map, must not be {@literal null}.
	 * @return the mapped update.
	 * @throws MappingException if an update value cannot be assigned to the property at its path.
	 * @since 4.3
	 */
	@Override
	public <T> PartialUpdate<T> writeUpdate(PartialUpdate<T> update) {

		Assert.notNull(update, "PartialUpdate must not be null");

		T value = update.getValue();
		PartialUpdate<T> mapped = (value != null ? new PartialUpdate<>(update.getId(), value)
				: new PartialUpdate<>(update.getId(), update.getTarget())).refreshTtl(update.isRefreshTtl());

		if (value != null) {

			RedisDocument document = RedisDocument.create();
			writeDocument(value, document);
			document.keySet().removeIf(documentTypeMapper::isTypeKey);

			List<Map.Entry<String, Object>> leaves = new ArrayList<>();
			document.forEach((key, element) -> collectLeaves(key, element, leaves));

			for (Map.Entry<String, Object> leaf : leaves) {
				mapped = mapped.set(leaf.getKey(), leaf.getValue());
			}
		}

		for (PropertyUpdate propertyUpdate : update.getPropertyUpdates()) {

			String path = propertyUpdate.getPropertyPath();

			if (UpdateCommand.DEL.equals(propertyUpdate.getCmd())) {
				mapped = mapped.del(path);
				continue;
			}

			Object propertyValue = propertyUpdate.getValue();
			Object documentValue = propertyValue != null ? toUpdateValue(update.getTarget(), path, propertyValue) : null;

			if (documentValue != null) {
				mapped = mapped.set(path, documentValue);
			}
		}

		return mapped;
	}

	private static void collectLeaves(String path, @Nullable Object value, List<Map.Entry<String, Object>> sink) {

		if (value == null) {
			return;
		}

		if (value instanceof RedisDocument document) {
			document.forEach((key, element) -> collectLeaves(path + "." + key, element, sink));
		} else if (value instanceof Map<?, ?> map) {
			map.forEach((key, element) -> collectLeaves(path + ".[" + key + "]", element, sink));
		} else if (value instanceof List<?> list) {
			for (int i = 0; i < list.size(); i++) {
				collectLeaves(path + ".[" + i + "]", list.get(i), sink);
			}
		} else {
			sink.add(Map.entry(path, value));
		}
	}

	@SuppressWarnings("NullAway")
	private @Nullable Object toUpdateValue(Class<?> target, String path, Object value) {

		RedisPersistentProperty property = getPropertyForPath(path, target);

		if (property == null) {

			RedisPersistentProperty owner = getPropertyForPath(path.replaceAll("\\.\\[.*\\]", ""), target);
			TypeInformation<?> typeHint = owner == null ? TypeInformation.OBJECT
					: owner.isMap() ? (owner.getTypeInformation().getMapValueType() != null
							? owner.getTypeInformation().getRequiredMapValueType()
							: TypeInformation.OBJECT) : owner.getTypeInformation().getActualType();

			return toUpdateValue(path, value, typeHint);
		}

		if (property.isAssociation()) {

			if (!property.isCollectionLike()) {
				return toReference(property.getTypeInformation(), value);
			}

			List<Object> references = new ArrayList<>();
			TypeInformation<?> referenceType = property.getTypeInformation().getRequiredComponentType()
					.getRequiredActualType();

			for (Object element : (Collection<?>) value) {

				String reference = toReference(referenceType, element);

				if (reference != null) {
					references.add(reference);
				}
			}

			return references;
		}

		if (property.isCollectionLike() && !isByteArray(property)) {

			Collection<?> collection = value instanceof Collection<?> c ? c : Collections.singleton(value);
			List<Object> list = new ArrayList<>(collection.size());
			writeCollection(path, collection, property.getTypeInformation().getRequiredActualType(), list);

			return list;
		}

		if (property.isMap()) {

			Map<Object, Object> map = new LinkedHashMap<>();

			if (value instanceof Map<?, ?> source) {
				map.putAll(source);
			} else if (value instanceof Map.Entry<?, ?> entry) {
				map.put(entry.getKey(), entry.getValue());
			} else {
				throw new MappingException(
						"Cannot set update value for map property '%s' to '%s'; Please use a Map or Map.Entry".formatted(path,
								value));
			}

			Map<String, Object> documentMap = new LinkedHashMap<>();
			writeMap(path, property.getMapValueType(), map, documentMap);

			return documentMap;
		}

		return toUpdateValue(path, value, property.getTypeInformation());
	}

	private @Nullable Object toUpdateValue(String path, Object value, TypeInformation<?> typeHint) {

		if (customConversions.hasCustomWriteTarget(value.getClass())) {

			if (!ClassUtils.isAssignable(typeHint.getType(), value.getClass())) {
				throw new MappingException(INVALID_TYPE_ASSIGNMENT.formatted(value.getClass(), path, typeHint.getType()));
			}

			return toDocumentValue(value, typeHint.getType());
		}

		if (value instanceof byte[]) {
			return value;
		}

		RedisDocument nested = RedisDocument.create();
		writeInternal(path, value, typeHint, nested);

		return nested;
	}

	@SuppressWarnings("NullAway")
	private @Nullable String toReference(TypeInformation<?> type, Object value) {

		RedisPersistentEntity<?> entity = mappingContext.getRequiredPersistentEntity(type);
		Object id = entity.getPropertyAccessor(value).getProperty(entity.getRequiredIdProperty());

		return id != null ? entity.getRequiredKeySpace() + ":" + id : null;
	}

	private @Nullable RedisPersistentProperty getPropertyForPath(String path, Class<?> type) {

		try {
			return mappingContext.getPersistentPropertyPath(path, type).getLeafProperty();
		} catch (Exception ignore) {
			return null;
		}
	}

	@SuppressWarnings("NullAway")
	private void writeInternal(String path, Object value, TypeInformation<?> typeHint, RedisDocument sink) {

		if (customConversions.hasCustomWriteTarget(value.getClass())) {

			Optional<Class<?>> targetType = customConversions.getCustomWriteTarget(value.getClass());

			if (targetType.isPresent() && ClassUtils.isAssignable(byte[].class, targetType.get())) {
				sink.put("_raw", toStoreValue(value));
			} else {

				if (!ClassUtils.isAssignable(typeHint.getType(), value.getClass())) {
					throw new MappingException(INVALID_TYPE_ASSIGNMENT.formatted(value.getClass(), path, typeHint.getType()));
				}

				if (toDocumentValue(value, typeHint.getType()) instanceof RedisDocument document) {
					sink.putAll(document);
				}
			}
			return;
		}

		if (value instanceof byte[]) {
			sink.put("_raw", value);
			return;
		}

		if (value.getClass() != typeHint.getType()) {
			documentTypeMapper.writeType(value.getClass(), sink);
		}

		RedisPersistentEntity<?> entity = mappingContext.getRequiredPersistentEntity(value.getClass());
		PersistentPropertyAccessor<Object> accessor = entity.getPropertyAccessor(value);

		entity.doWithProperties((PropertyHandler<RedisPersistentProperty>) persistentProperty -> {

			String key = persistentProperty.getName();
			Object propertyValue = accessor.getProperty(persistentProperty);

			if (propertyValue == null) {
				return;
			}

			if (persistentProperty.isIdProperty()) {
				sink.put(key, toStoreValue(propertyValue));
				return;
			}

			if (persistentProperty.isMap()) {

				Map<String, Object> map = new LinkedHashMap<>();
				writeMap(nestedPath(path, key), persistentProperty.getMapValueType(), (Map<?, ?>) propertyValue, map);

				if (!map.isEmpty()) {
					sink.put(key, map);
				}
			} else if (persistentProperty.isCollectionLike() && !isByteArray(persistentProperty)) {

				List<Object> list = new ArrayList<>();

				if (Iterable.class.isAssignableFrom(propertyValue.getClass())) {
					writeCollection(nestedPath(path, key), (Iterable<?>) propertyValue,
							persistentProperty.getTypeInformation().getRequiredComponentType(), list);
				} else if (propertyValue.getClass().isArray()) {
					writeCollection(nestedPath(path, key), CollectionUtils.arrayToList(propertyValue),
							persistentProperty.getTypeInformation().getRequiredComponentType(), list);
				} else {
					throw new RuntimeException("Don't know how to handle " + propertyValue.getClass() + " type collection");
				}

				if (!list.isEmpty()) {
					sink.put(key, list);
				}
			} else if (customConversions.isSimpleType(ProxyUtils.getUserClass(propertyValue.getClass()))) {

				Object documentValue = toDocumentValue(propertyValue, persistentProperty.getType());

				if (documentValue != null) {
					sink.put(key, documentValue);
				}
			} else {

				RedisDocument nested = RedisDocument.create();
				writeInternal(nestedPath(path, key), propertyValue,
						persistentProperty.getTypeInformation().getRequiredActualType(), nested);

				if (!nested.isEmpty()) {
					sink.put(key, nested);
				}
			}
		});

		writeAssociation(entity, value, sink);
	}

	private void writeAssociation(RedisPersistentEntity<?> entity, Object value, RedisDocument sink) {

		PersistentPropertyAccessor<Object> accessor = entity.getPropertyAccessor(value);

		entity.doWithAssociations((AssociationHandler<RedisPersistentProperty>) association -> {

			Object refObject = accessor.getProperty(association.getInverse());

			if (refObject == null) {
				return;
			}

			String key = association.getInverse().getName();

			if (association.getInverse().isCollectionLike()) {

				RedisPersistentEntity<?> ref = mappingContext.getRequiredPersistentEntity(
						association.getInverse().getTypeInformation().getRequiredComponentType().getRequiredActualType());

				List<Object> references = new ArrayList<>();

				for (Object o : (Collection<?>) refObject) {

					Object refId = ref.getPropertyAccessor(o).getProperty(ref.getRequiredIdProperty());

					if (refId != null) {
						references.add(ref.getRequiredKeySpace() + ":" + refId);
					}
				}

				sink.put(key, references);
			} else {

				RedisPersistentEntity<?> ref = mappingContext
						.getRequiredPersistentEntity(association.getInverse().getTypeInformation());
				Object refId = ref.getPropertyAccessor(refObject).getProperty(ref.getRequiredIdProperty());

				if (refId != null) {
					sink.put(key, ref.getRequiredKeySpace() + ":" + refId);
				}
			}
		});
	}

	private void writeCollection(String path, Iterable<?> values, TypeInformation<?> typeHint, List<Object> sink) {

		for (Object value : values) {

			if (value == null) {
				break;
			}

			String currentPath = nestedPath(path, "[" + sink.size() + "]");

			if (!ClassUtils.isAssignable(typeHint.getType(), value.getClass())) {
				throw new MappingException(
						INVALID_TYPE_ASSIGNMENT.formatted(value.getClass(), currentPath, typeHint.getType()));
			}

			if (value instanceof byte[] || customConversions.hasCustomWriteTarget(value.getClass())) {

				Object documentValue = toDocumentValue(value, typeHint.getType());

				if (documentValue != null) {
					sink.add(documentValue);
				}
			} else {

				RedisDocument nested = RedisDocument.create();
				writeInternal(currentPath, value, typeHint, nested);
				sink.add(nested);
			}
		}
	}

	private void writeMap(String path, Class<?> mapValueType, Map<?, ?> source, Map<String, Object> sink) {

		for (Map.Entry<?, ?> entry : source.entrySet()) {

			if (entry.getValue() == null || entry.getKey() == null) {
				continue;
			}

			String key = mapMapKey(entry.getKey());
			String currentPath = nestedPath(path, "[" + key + "]");

			if (!ClassUtils.isAssignable(mapValueType, entry.getValue().getClass())) {
				throw new MappingException(
						INVALID_TYPE_ASSIGNMENT.formatted(entry.getValue().getClass(), currentPath, mapValueType));
			}

			if (entry.getValue() instanceof byte[] || customConversions.hasCustomWriteTarget(entry.getValue().getClass())) {

				Object documentValue = toDocumentValue(entry.getValue(), mapValueType);

				if (documentValue != null) {
					sink.put(key, documentValue);
				}
			} else {

				RedisDocument nested = RedisDocument.create();
				writeInternal(currentPath, entry.getValue(), TypeInformation.of(mapValueType), nested);
				sink.put(key, nested);
			}
		}
	}

	private static String nestedPath(String path, String name) {
		return path.isEmpty() ? name : path + "." + name;
	}

	@SuppressWarnings("NullAway")
	private @Nullable Object toDocumentValue(@Nullable Object value, Class<?> propertyType) {

		if (value == null || (value instanceof Optional<?> optional && optional.isEmpty())) {
			return null;
		}

		if (value instanceof byte[]) {
			return value;
		}

		if (!customConversions.hasCustomWriteTarget(value.getClass())) {
			return null;
		}

		Optional<Class<?>> targetType = customConversions.getCustomWriteTarget(value.getClass());

		if (targetType.filter(it -> ClassUtils.isAssignable(Map.class, it)).isPresent()) {

			Map<?, ?> map = (Map<?, ?>) conversionService.convert(value, targetType.get());
			RedisDocument document = RedisDocument.create();

			for (Map.Entry<?, ?> entry : map.entrySet()) {
				document.put(String.valueOf(entry.getKey()), toBytes(entry.getValue()));
			}

			return document;
		}

		if (targetType.filter(it -> ClassUtils.isAssignable(byte[].class, it)).isEmpty()) {
			throw new IllegalArgumentException(
					"Cannot convert value '%s' of type %s to bytes".formatted(value, value.getClass()));
		}

		Object storeValue = toStoreValue(value);

		// TODO: Revisit the concept behind typing and whether we can align with the Mongo way of thinking here.
		if (!propertyType.isPrimitive() && customConversions.isSimpleType(value.getClass())
				&& value.getClass() != propertyType) {
			RedisDocument typeHint = RedisDocument.create();
			documentTypeMapper.writeType(value.getClass(), typeHint);

			return new AliasedValue(typeHint, storeValue);
		}

		return storeValue;
	}

	@SuppressWarnings("NullAway")
	private Object toStoreValue(Object value) {

		if (value instanceof String || value instanceof Number || value instanceof Boolean || value instanceof byte[]) {
			return value;
		}

		if (value instanceof Enum<?> enumValue) {
			return enumValue.name();
		}

		return toBytes(value);
	}

	@SuppressWarnings({ "unchecked", "NullAway" })
	private <T> @Nullable T fromDocumentValue(@Nullable Object value, Class<T> type) {

		if (value instanceof AliasedValue v) {

			Class<?> typeToUse = documentTypeMapper.readType(v.typeHint(), TypeInformation.of(type)).getType();
			return (T) fromDocumentValue(v.value(), typeToUse);
		}

		if (value == null || ClassUtils.isAssignableValue(type, value)) {
			return (T) value;
		}

		return fromBytes(toBytes(value), type);
	}

	private TypeInformation<?> readType(@Nullable Object element, TypeInformation<?> basicType) {

		if (element instanceof RedisDocument document) {
			return documentTypeMapper.readType(document, basicType);
		}

		if (element instanceof AliasedValue v) {
			return documentTypeMapper.readType(v.typeHint(), basicType);
		}

		return basicType;
	}

	@SuppressWarnings("NullAway")
	private @Nullable Object readCollectionOrArray(Class<?> collectionType, Class<?> valueType, List<?> source) {

		boolean isArray = collectionType.isArray();
		Class<?> collectionTypeToUse = isArray ? ArrayList.class : collectionType;
		Class<?> valueTypeToUse = valueType;

		if (collectionTypeToUse == EnumSet.class && !source.isEmpty()) {
			valueTypeToUse = readType(source.get(0), TypeInformation.of(valueType)).getType();
		}

		Collection<Object> target = CollectionFactory.createCollection(collectionTypeToUse, valueTypeToUse, source.size());

		for (Object element : source) {

			Class<?> typeToUse = readType(element, TypeInformation.of(valueType)).getType();

			if (element instanceof RedisDocument document) {
				target.add(readInternal(typeToUse, document));
			} else {
				target.add(fromDocumentValue(element, typeToUse));
			}
		}

		return isArray ? toArray(target, collectionType, valueType) : (target.isEmpty() ? null : target);
	}

	private @Nullable Map<?, ?> readMapOfSimpleTypes(Class<?> mapType, Class<?> keyType, Class<?> valueType,
			Map<String, Object> source) {

		Map<Object, Object> target = CollectionFactory.createMap(mapType, source.size());

		source.forEach((key, value) -> target.put(extractMapKey(key, keyType), fromDocumentValue(value, valueType)));

		return target.isEmpty() ? null : target;
	}

	private @Nullable Map<?, ?> readMapOfComplexTypes(Class<?> mapType, Class<?> keyType, Class<?> valueType,
			Map<String, Object> source) {

		Map<Object, Object> target = CollectionFactory.createMap(mapType, source.size());

		source.forEach((key, value) -> {

			Object mapValue = value instanceof RedisDocument document
					? readInternal(documentTypeMapper.readType(document, TypeInformation.of(valueType)).getType(), document)
					: fromDocumentValue(value, valueType);

			target.put(extractMapKey(key, keyType), mapValue);
		});

		return target.isEmpty() ? null : target;
	}

	private <R> @Nullable R readInternal(Class<R> type, RedisDocument source) {
		return source.isEmpty() ? null : doReadInternal(type, source);
	}

	private @Nullable Object extractMapKey(String key, Class<?> targetType) {

		if (ClassUtils.isAssignable(targetType, key.getClass())) {
			return key;
		}

		return conversionService.convert(toBytes(key), targetType);
	}

	/**
	 * Convert given source to binary representation using the underlying {@link ConversionService}.
	 *
	 * @param source
	 * @return
	 * @throws ConverterNotFoundException
	 */
	public byte @Nullable [] toBytes(Object source) {

		if (source instanceof byte[] bytes) {
			return bytes;
		}

		return conversionService.convert(source, byte[].class);
	}

	/**
	 * Convert given binary representation to desired target type using the underlying {@link ConversionService}.
	 *
	 * @param source
	 * @param type
	 * @return
	 * @throws ConverterNotFoundException
	 */
	public <T> @Nullable T fromBytes(byte[] source, Class<T> type) {

		if (type.isInstance(source)) {
			return type.cast(source);
		}

		return conversionService.convert(source, type);
	}

	/**
	 * Converts a given {@link Collection} into an array considering primitive types.
	 *
	 * @param source {@link Collection} of values to be added to the array.
	 * @param arrayType {@link Class} of array.
	 * @param valueType to be used for conversion before setting the actual value.
	 * @return
	 */
	private @Nullable Object toArray(Collection<Object> source, Class<?> arrayType, Class<?> valueType) {

		if (source.isEmpty()) {
			return null;
		}

		if (!ClassUtils.isPrimitiveArray(arrayType)) {
			return source.toArray((Object[]) Array.newInstance(valueType, source.size()));
		}

		Object targetArray = Array.newInstance(valueType, source.size());
		Iterator<Object> iterator = source.iterator();
		int i = 0;
		while (iterator.hasNext()) {
			Array.set(targetArray, i, conversionService.convert(iterator.next(), valueType));
			i++;
		}
		return i > 0 ? targetArray : null;
	}

	public void setIndexResolver(IndexResolver indexResolver) {
		this.indexResolver = indexResolver;
	}

	public void setReferenceResolver(ReferenceResolver referenceResolver) {
		this.referenceResolver = referenceResolver;
	}

	/**
	 * Set {@link CustomConversions} to be applied.
	 *
	 * @param customConversions
	 */
	public void setCustomConversions(@Nullable CustomConversions customConversions) {
		this.customConversions = customConversions != null ? customConversions : new RedisCustomConversions();
		this.hashDialect.setCustomConversions(this.customConversions);
	}

	@Override
	public RedisMappingContext getMappingContext() {
		return this.mappingContext;
	}

	@Nullable
	@Override
	public IndexResolver getIndexResolver() {
		return this.indexResolver;
	}

	@Override
	public EntityInstantiators getEntityInstantiators() {
		return entityInstantiators;
	}

	@Override
	public ConversionService getConversionService() {
		return this.conversionService;
	}

	@Override
	public void afterPropertiesSet() {
		this.initializeConverters();
	}

	private void initializeConverters() {
		customConversions.registerConvertersIn(conversionService);
	}

	private static boolean isByteArray(RedisPersistentProperty property) {
		return property.getType().equals(byte[].class);
	}

	private class DocumentParameterValueProvider implements PropertyValueProvider<RedisPersistentProperty> {

		private final RedisDocument source;
		private final ConversionService conversionService;

		DocumentParameterValueProvider(RedisDocument source, ConversionService conversionService) {

			this.source = source;
			this.conversionService = conversionService;
		}

		@Override
		@SuppressWarnings("unchecked")
		public <T> @Nullable T getPropertyValue(RedisPersistentProperty property) {

			Object value = readProperty(source, property);

			if (value == null || ClassUtils.isAssignableValue(property.getType(), value)) {
				return (T) value;
			}

			return (T) conversionService.convert(value, property.getType());
		}

	}

	enum NaturalOrderingKeyComparator implements Comparator<String> {

		INSTANCE;

		public int compare(String s1, String s2) {

			int s1offset = 0;
			int s2offset = 0;

			while (s1offset < s1.length() && s2offset < s2.length()) {

				Part thisPart = extractPart(s1, s1offset);
				Part thatPart = extractPart(s2, s2offset);

				int result = thisPart.compareTo(thatPart);

				if (result != 0) {
					return result;
				}

				s1offset += thisPart.length();
				s2offset += thatPart.length();
			}

			return 0;
		}

		private Part extractPart(String source, int offset) {

			StringBuilder builder = new StringBuilder();

			char c = source.charAt(offset);
			builder.append(c);

			boolean isDigit = Character.isDigit(c);
			for (int i = offset + 1; i < source.length(); i++) {

				c = source.charAt(i);
				if ((isDigit && !Character.isDigit(c)) || (!isDigit && Character.isDigit(c))) {
					break;
				}
				builder.append(c);
			}

			return new Part(builder.toString(), isDigit);
		}

		private static class Part implements Comparable<Part> {

			private final String rawValue;
			private final @Nullable Long longValue;

			Part(String value, boolean isDigit) {

				this.rawValue = value;
				this.longValue = isDigit ? Long.valueOf(value) : null;
			}

			boolean isNumeric() {
				return longValue != null;
			}

			int length() {
				return rawValue.length();
			}

			@Override
			@SuppressWarnings("NullAway")
			public int compareTo(Part that) {

				if (this.isNumeric() && that.isNumeric()) {
					return this.longValue.compareTo(that.longValue);
				}

				return this.rawValue.compareTo(that.rawValue);
			}

		}

	}

	/**
	 * Value object representing a Redis Hash/Object identifier composed from keyspace and object id in the form of
	 * {@literal keyspace:id}.
	 *
	 * @author Mark Paluch
	 * @author Stefan Berger
	 * @since 1.8.10
	 */
	public static class KeyspaceIdentifier {

		public static final String PHANTOM = "phantom";
		public static final String DELIMITER = ":";
		public static final String PHANTOM_SUFFIX = DELIMITER + PHANTOM;

		private final String keyspace;
		private final String id;
		private final boolean phantomKey;

		private KeyspaceIdentifier(String keyspace, String id, boolean phantomKey) {

			this.keyspace = keyspace;
			this.id = id;
			this.phantomKey = phantomKey;
		}

		/**
		 * Parse a {@code key} into {@link KeyspaceIdentifier}.
		 *
		 * @param key the key representation.
		 * @return {@link KeyspaceIdentifier} for the given key.
		 */
		public static KeyspaceIdentifier of(String key) {

			Assert.isTrue(isValid(key), () -> "Invalid key %s".formatted(key));

			boolean phantomKey = key.endsWith(PHANTOM_SUFFIX);
			int keyspaceEndIndex = key.indexOf(DELIMITER);
			String keyspace = key.substring(0, keyspaceEndIndex);
			String id;

			if (phantomKey) {
				id = key.substring(keyspaceEndIndex + 1, key.length() - PHANTOM_SUFFIX.length());
			} else {
				id = key.substring(keyspaceEndIndex + 1);
			}

			return new KeyspaceIdentifier(keyspace, id, phantomKey);
		}

		/**
		 * Check whether the {@code key} is valid, in particular whether the key contains a keyspace and an id part in the
		 * form of {@literal keyspace:id}.
		 *
		 * @param key the key.
		 * @return {@literal true} if the key is valid.
		 */
		public static boolean isValid(@Nullable String key) {

			if (key == null) {
				return false;
			}

			int keyspaceEndIndex = key.indexOf(DELIMITER);

			return keyspaceEndIndex > 0 && key.length() > keyspaceEndIndex;
		}

		public String getKeyspace() {
			return this.keyspace;
		}

		public String getId() {
			return this.id;
		}

		public boolean isPhantomKey() {
			return this.phantomKey;
		}

	}

	/**
	 * Value object representing a binary Redis Hash/Object identifier composed from keyspace and object id in the form of
	 * {@literal keyspace:id}.
	 *
	 * @author Mark Paluch
	 * @author Stefan Berger
	 * @since 1.8.10
	 */
	public static class BinaryKeyspaceIdentifier {

		public static final byte[] PHANTOM = KeyspaceIdentifier.PHANTOM.getBytes();
		public static final byte DELIMITER = ':';
		public static final byte[] PHANTOM_SUFFIX = ByteUtils.concat(new byte[] { DELIMITER }, PHANTOM);

		private final byte[] keyspace;
		private final byte[] id;
		private final boolean phantomKey;

		private BinaryKeyspaceIdentifier(byte[] keyspace, byte[] id, boolean phantomKey) {

			this.keyspace = keyspace;
			this.id = id;
			this.phantomKey = phantomKey;
		}

		/**
		 * Parse a binary {@code key} into {@link BinaryKeyspaceIdentifier}.
		 *
		 * @param key the binary key representation.
		 * @return {@link BinaryKeyspaceIdentifier} for binary key.
		 */
		public static BinaryKeyspaceIdentifier of(byte[] key) {

			Assert.isTrue(isValid(key), () -> "Invalid key %s".formatted(ByteUtils.toString(key)));

			boolean phantomKey = ByteUtils.startsWith(key, PHANTOM_SUFFIX, key.length - PHANTOM_SUFFIX.length);

			int keyspaceEndIndex = ByteUtils.indexOf(key, DELIMITER);
			byte[] keyspace = extractKeyspace(key, keyspaceEndIndex);
			byte[] id = extractId(key, phantomKey, keyspaceEndIndex);

			return new BinaryKeyspaceIdentifier(keyspace, id, phantomKey);
		}

		/**
		 * Check whether the {@code key} is valid, in particular whether the key contains a keyspace and an id part in the
		 * form of {@literal keyspace:id}.
		 *
		 * @param key the key.
		 * @return {@literal true} if the key is valid.
		 */
		public static boolean isValid(byte[] key) {

			if (key.length == 0) {
				return false;
			}

			int keyspaceEndIndex = ByteUtils.indexOf(key, DELIMITER);

			return keyspaceEndIndex > 0 && key.length > keyspaceEndIndex;
		}

		private static byte[] extractId(byte[] key, boolean phantomKey, int keyspaceEndIndex) {

			int idSize;

			if (phantomKey) {
				idSize = (key.length - PHANTOM_SUFFIX.length) - (keyspaceEndIndex + 1);
			} else {

				idSize = key.length - (keyspaceEndIndex + 1);
			}

			byte[] id = new byte[idSize];
			System.arraycopy(key, keyspaceEndIndex + 1, id, 0, idSize);

			return id;
		}

		private static byte[] extractKeyspace(byte[] key, int keyspaceEndIndex) {

			byte[] keyspace = new byte[keyspaceEndIndex];
			System.arraycopy(key, 0, keyspace, 0, keyspaceEndIndex);

			return keyspace;
		}

		public byte[] getKeyspace() {
			return this.keyspace;
		}

		public byte[] getId() {
			return this.id;
		}

		public boolean isPhantomKey() {
			return this.phantomKey;
		}

	}

}
