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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;

/**
 * Synthetic object graph as tree of key-value pairs. A {@code RedisDocument} is a view of a domain model to allow
 * bidirectional transformations between a normalized and a storage-specific representation. Documents are produced by a
 * converter for consumption by a storage format and vice versa.
 * <p>
 * Typically, on serialization custom converters, enum conversion, object to key-value, and {@code Map} decomposition
 * produces a document that can be used by a storage engine for translation into its storage-specific representation.
 * For deserialization, storage formats produce a document that is then used by converters for conversion into
 * materialized objects. Translating a document into a storage layout such as a Redis hash or a JSON document is left to
 * subsequent components.
 * <p>
 * Values are restricted to:
 * <ul>
 * <li>Simple values of type {@code String}, {@code Number}, {@code Boolean}, or {@code byte[]}.
 * <li>{@link AliasedValue} for values that require a type hint.
 * <li>Nested documents representing objects and maps.
 * <li>Lists and maps containing simple values, typed values, or nested documents.
 * </ul>
 *
 * @author Mark Paluch
 * @since 4.3
 */
public interface RedisDocument extends Map<String, @Nullable Object> {

	/**
	 * Create an empty, mutable {@code RedisDocument}.
	 *
	 * @return the new {@code RedisDocument}.
	 */
	static RedisDocument create() {
		return new MapRedisDocument();
	}

	/**
	 * Create a {@code RedisDocument} from a {@link Map} containing key-value pairs and sub-documents.
	 *
	 * @param map source map containing key-value pairs and sub-documents, must not be {@literal null}.
	 * @return a new {@code RedisDocument}.
	 */
	static RedisDocument from(Map<String, ?> map) {

		Assert.notNull(map, "Map must not be null");

		if (map instanceof LinkedHashMap) {
			return new MapRedisDocument(map);
		}

		return new MapRedisDocument(new LinkedHashMap<>(map));
	}

	@Nullable
	String getId();

	void setId(@Nullable String id);

	/**
	 * Associate the given value with the key, replacing any existing value.
	 *
	 * @param key the key.
	 * @param value the value to store.
	 * @return this document.
	 */
	default RedisDocument append(String key, @Nullable Object value) {

		put(key, value);
		return this;
	}

	/**
	 * Return the nested document for the given key.
	 *
	 * @param key the key.
	 * @return the nested document, or {@literal null} if the key is absent or maps to {@literal null}.
	 * @throws ClassCastException if the key maps to a non-null value of a different type.
	 */
	default @Nullable RedisDocument getDocument(String key) {
		return get(key, RedisDocument.class);
	}

	/**
	 * Return the list for the given key.
	 *
	 * @param key the key.
	 * @return the list, or {@literal null} if the key is absent or maps to {@literal null}.
	 * @throws ClassCastException if the key maps to a non-null value of a different type.
	 */
	@SuppressWarnings("unchecked")
	default @Nullable List<Object> getList(String key) {
		return get(key, List.class);
	}

	/**
	 * Returns the value to which the specified {@code key} is mapped, or {@literal null} if this document contains no
	 * mapping for the key. The value is casted within the method which makes it useful for calling code as it does not
	 * require casting on the calling side. If the value type is not assignable to {@code type}, then this method throws
	 * {@link ClassCastException}.
	 *
	 * @param key the key whose associated value is to be returned
	 * @param type the expected return value type.
	 * @param <T> expected return type.
	 * @return the value to which the specified key is mapped, or {@literal null} if this document contains no mapping for
	 *         the key.
	 * @throws ClassCastException if the value of the given key is not of {@code type T}.
	 */
	@Nullable
	default <T> T get(String key, Class<T> type) {

		Assert.notNull(key, "Key must not be null");
		Assert.notNull(type, "Type must not be null");

		Object value = get(key);

		if (value == null || type.isInstance(value)) {
			return type.cast(value);
		}

		throw new ClassCastException(
				"Value for key '%s' is a %s, not a %s".formatted(key, value.getClass().getName(), type.getSimpleName()));
	}

}
