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
package org.springframework.data.redis.core.convert;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

import org.springframework.core.convert.ConversionService;
import org.springframework.data.convert.CustomConversions;
import org.springframework.data.core.TypeInformation;
import org.springframework.data.mapping.AssociationHandler;
import org.springframework.data.mapping.PropertyHandler;
import org.springframework.data.mapping.context.MappingContext;
import org.springframework.data.redis.core.PartialUpdate;
import org.springframework.data.redis.core.PartialUpdate.PropertyUpdate;
import org.springframework.data.redis.core.PartialUpdate.UpdateCommand;
import org.springframework.data.redis.core.mapping.RedisPersistentEntity;
import org.springframework.data.redis.core.mapping.RedisPersistentProperty;

/**
 * {@link HashDialect} representing objects as a flat {@link Bucket} of binary values. Objects are represented as
 * {@code path.name}, maps as {@code path.[key]}, lists as {@code path.[index]} and {@link AliasedValue} as {@code path}
 * along with its type hint entries as {@code path.<key>}. Reading uses mapping metadata of the target type to tell
 * lists, maps and objects apart.
 *
 * @author Christoph Strobl
 * @author Greg Turnquist
 * @author Mark Paluch
 * @author Golam Mazid Sajib
 * @author Leehyoungwoo
 * @since 4.3
 */
public class SimpleRedisHashDialect implements HashDialect {

	private static final Pattern ROOT_ELEMENT = Pattern.compile("^\\[[^\\]]*\\]");

	private final MappingContext<? extends RedisPersistentEntity<?>, ? extends RedisPersistentProperty> mappingContext;
	private final ConversionService conversionService;
	private final RedisDocumentTypeMapper typeMapper;
	private final Comparator<String> listKeyComparator = Comparator
			.nullsFirst(MappingRedisConverter.NaturalOrderingKeyComparator.INSTANCE);

	private CustomConversions customConversions;

	public SimpleRedisHashDialect(RedisConverter converter) {

		this.mappingContext = converter.getMappingContext();
		this.conversionService = converter.getConversionService();
		this.typeMapper = converter.getTypeMapper();
		this.customConversions = converter.getCustomConversions();
	}

	public SimpleRedisHashDialect(
			MappingContext<? extends RedisPersistentEntity<?>, ? extends RedisPersistentProperty> mappingContext,
			ConversionService conversionService, RedisDocumentTypeMapper typeMapper, CustomConversions customConversions) {

		this.mappingContext = mappingContext;
		this.conversionService = conversionService;
		this.typeMapper = typeMapper;
		this.customConversions = customConversions;
	}

	void setCustomConversions(CustomConversions customConversions) {
		this.customConversions = customConversions;
	}

	@Override
	@SuppressWarnings("NullAway")
	public RedisDocument read(Class<?> type, Bucket bucket) {

		TypeInformation<?> readType = typeMapper.readType(toBucketView("", bucket), TypeInformation.of(type));
		RedisDocument sink = RedisDocument.create();

		if (readType.isCollectionLike()) {

			readTypeHint("", bucket, sink);

			Set<String> elements = new LinkedHashSet<>();
			for (String key : bucket.keySet()) {

				Matcher matcher = ROOT_ELEMENT.matcher(key);
				if (matcher.find()) {
					elements.add(matcher.group());
				}
			}

			for (String element : elements) {

				Object value = readProperty(element, bucket, TypeInformation.OBJECT);
				if (value != null) {
					sink.put(element, value);
				}
			}

			return sink;
		}

		readInternal("", readType, bucket, sink);

		return sink;
	}

	@Override
	public void write(RedisDocument source, Bucket sink) {
		writeInternal("", source, sink);
	}

	@Override
	public void write(PartialUpdate<?> source, Bucket sink) {

		for (PropertyUpdate update : source.getPropertyUpdates()) {
			if (UpdateCommand.SET.equals(update.getCmd())) {
				writeValue(update.getPropertyPath(), update.getValue(), sink);
			}
		}
	}

	@Override
	public boolean belongsTo(String field, String path) {
		return field.equals(path) || field.startsWith(path + ".");
	}

	private void readInternal(String path, TypeInformation<?> type, Bucket bucket, RedisDocument sink) {

		String prefix = path.isEmpty() ? "" : path + ".";
		TypeInformation<?> readType = typeMapper.readType(toBucketView(path, bucket), type);

		readTypeHint(path, bucket, sink);

		if (customConversions.hasCustomReadTarget(Map.class, readType.getType())) {

			Bucket partial = path.isEmpty() ? bucket : bucket.extract(prefix);

			for (Map.Entry<String, byte[]> entry : partial.entrySet()) {

				String key = entry.getKey().substring(prefix.length());
				if (!typeMapper.isTypeKey(key)) {
					sink.put(key, entry.getValue());
				}
			}
			return;
		}

		if (conversionService.canConvert(byte[].class, readType.getType())) {

			byte[] raw = bucket.get(path.isEmpty() ? "_raw" : path);
			if (raw != null) {
				sink.put("_raw", raw);
			}
			return;
		}

		RedisPersistentEntity<?> entity = mappingContext.getRequiredPersistentEntity(readType);

		entity.doWithProperties((PropertyHandler<RedisPersistentProperty>) persistentProperty -> {

			Object value = readProperty(prefix + persistentProperty.getName(), bucket,
					persistentProperty.getTypeInformation());

			if (value != null) {
				sink.put(persistentProperty.getName(), value);
			}
		});

		entity.doWithAssociations((AssociationHandler<RedisPersistentProperty>) association -> {

			String currentPath = prefix + association.getInverse().getName();

			if (association.getInverse().isCollectionLike()) {

				List<String> keys = new ArrayList<>(bucket.extract(currentPath + ".[").keySet());
				keys.sort(listKeyComparator);

				List<Object> references = new ArrayList<>(keys.size());
				keys.forEach(key -> references.add(bucket.get(key)));

				if (!references.isEmpty()) {
					sink.put(association.getInverse().getName(), references);
				}
			} else {

				byte[] reference = bucket.get(currentPath);
				if (reference != null) {
					sink.put(association.getInverse().getName(), reference);
				}
			}
		});
	}

	@SuppressWarnings("NullAway")
	private @Nullable Object readProperty(String path, Bucket bucket, TypeInformation<?> type) {

		TypeInformation<?> typeInformation = typeMapper.readType(toBucketView(path, bucket), type);

		if (typeInformation.isMap()) {

			TypeInformation<?> valueType = typeInformation.getMapValueType() != null ? typeInformation.getMapValueType()
					: TypeInformation.OBJECT;
			Map<String, Object> map = new LinkedHashMap<>();

			for (String key : bucket.extractAllKeysFor(path)) {

				Object value = readProperty(key, bucket, valueType);
				if (value != null) {
					map.put(key.substring(path.length() + 2, key.length() - 1), value);
				}
			}

			return map.isEmpty() ? null : map;
		}

		if (typeInformation.isCollectionLike() && (!isByteArray(typeInformation) || !bucket.hasValue(path))) {

			TypeInformation<?> componentType = typeInformation.getComponentType() != null ? typeInformation.getComponentType()
					: TypeInformation.OBJECT;
			List<String> keys = new ArrayList<>(bucket.extractAllKeysFor(path));
			keys.sort(listKeyComparator);

			List<Object> list = new ArrayList<>(keys.size());

			for (String key : keys) {

				Object value = readProperty(key, bucket, componentType);
				if (value != null) {
					list.add(value);
				}
			}

			return list.isEmpty() ? null : list;
		}

		if (mappingContext.getPersistentEntity(typeInformation) != null
				&& !conversionService.canConvert(byte[].class, typeInformation.getRequiredActualType().getType())) {

			if (bucket.extract(path + ".").isEmpty()) {
				return null;
			}

			RedisDocument nested = RedisDocument.create();
			readInternal(path, typeInformation, bucket, nested);

			return nested.isEmpty() ? null : nested;
		}

		byte[] value = bucket.get(path);

		if (value == null) {
			return null;
		}

		TypeInformation<?> hintedType = typeMapper.readType(toBucketView(path, bucket));

		if (hintedType == null) {
			return value;
		}

		RedisDocument typeHint = RedisDocument.create();
		typeMapper.writeType(hintedType, typeHint);

		return new AliasedValue(typeHint, value);
	}

	private void readTypeHint(String path, Bucket bucket, RedisDocument sink) {

		TypeInformation<?> hintedType = typeMapper.readType(toBucketView(path, bucket));

		if (hintedType != null) {
			typeMapper.writeType(hintedType, sink);
		}
	}

	private void writeInternal(String path, RedisDocument source, Bucket sink) {
		source.forEach((key, value) -> writeValue(path.isEmpty() ? key : path + "." + key, value, sink));
	}

	private void writeValue(String path, @Nullable Object value, Bucket sink) {

		if (value == null) {
			return;
		}

		if (value instanceof RedisDocument document) {
			writeInternal(path, document, sink);
		} else if (value instanceof Map<?, ?> map) {
			map.forEach((key, element) -> writeValue(path + ".[" + key + "]", element, sink));
		} else if (value instanceof List<?> list) {

			for (int i = 0; i < list.size(); i++) {
				writeValue(path + ".[" + i + "]", list.get(i), sink);
			}
		} else if (value instanceof AliasedValue v) {

			writeValue(path, v.value(), sink);
			writeInternal(path, v.typeHint(), sink);
		} else {
			sink.put(path, toBytes(value));
		}
	}

	private byte @Nullable [] toBytes(Object source) {

		if (source instanceof byte[] bytes) {
			return bytes;
		}

		return conversionService.convert(source, byte[].class);
	}

	private <T> @Nullable T fromBytes(byte[] source, Class<T> type) {

		if (type.isInstance(source)) {
			return type.cast(source);
		}

		return conversionService.convert(source, type);
	}

	private RedisDocument toBucketView(String path, Bucket bucket) {
		return new BucketView(bucket, path.isEmpty() ? "" : path + ".");
	}

	private static boolean isByteArray(TypeInformation<?> type) {
		return type.getType().equals(byte[].class);
	}

	/**
	 * Read-only {@link RedisDocument} view of the bucket entries below a prefix, resolving values lazily as
	 * {@link String}.
	 */
	private class BucketView extends AbstractMap<String, @Nullable Object> implements RedisDocument {

		private final Bucket bucket;
		private final String prefix;

		BucketView(Bucket bucket, String prefix) {
			this.bucket = bucket;
			this.prefix = prefix;
		}

		@Override
		public @Nullable String getId() {
			return null;
		}

		@Override
		public void setId(@Nullable String id) {

		}

		@Override
		public @Nullable Object get(Object key) {

			byte[] value = bucket.get(prefix + key);
			return value != null ? fromBytes(value, String.class) : null;
		}

		@Override
		public Set<Entry<String, @Nullable Object>> entrySet() {

			Map<String, @Nullable Object> entries = new LinkedHashMap<>();
			bucket.extract(prefix).entrySet().forEach(
					entry -> entries.put(entry.getKey().substring(prefix.length()), fromBytes(entry.getValue(), String.class)));

			return Collections.unmodifiableMap(entries).entrySet();
		}

	}

}
