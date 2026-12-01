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
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;

import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;
import org.springframework.util.ObjectUtils;

/**
 * {@link RedisDocument} backed by a {@link LinkedHashMap}.
 *
 * @author Mark Paluch
 * @since 4.3
 */
class MapRedisDocument extends AbstractMap<String, Object> implements RedisDocument {

	private final Map<String, Object> documentAsMap;

	private @Nullable String id;

	public MapRedisDocument() {
		this.documentAsMap = new LinkedHashMap<>();
	}

	public MapRedisDocument(Map<String, ?> map) {
		this.documentAsMap = (Map<String, Object>) map;
	}

	@Override
	public @Nullable String getId() {
		return id;
	}

	@Override
	public void setId(@Nullable String id) {
		this.id = id;
	}

	@Override
	public @Nullable Object get(@Nullable Object key) {
		return documentAsMap.get(key);
	}

	@Override
	public boolean containsKey(@Nullable Object key) {
		return documentAsMap.containsKey(key);
	}

	@Override
	public @Nullable Object put(String key, Object value) {

		Assert.notNull(key, "Key must not be null");

		return documentAsMap.put(key, value);
	}

	@Override
	public void replaceAll(BiFunction<? super String, ? super Object, ?> function) {
		documentAsMap.replaceAll(function);
	}

	@Override
	public @Nullable Object remove(@Nullable Object key) {
		return documentAsMap.remove(key);
	}

	@Override
	public void clear() {
		documentAsMap.clear();
	}

	@Override
	public int size() {
		return documentAsMap.size();
	}

	@Override
	public Set<String> keySet() {
		return documentAsMap.keySet();
	}

	@Override
	public Collection<Object> values() {
		return documentAsMap.values();
	}

	@Override
	public Set<Entry<String, Object>> entrySet() {
		return documentAsMap.entrySet();
	}

	@Override
	public boolean equals(Object o) {
		if (!(o instanceof MapRedisDocument that)) {
			return false;
		}
		if (!super.equals(o)) {
			return false;
		}
		if (!ObjectUtils.nullSafeEquals(documentAsMap, that.documentAsMap)) {
			return false;
		}
		return ObjectUtils.nullSafeEquals(id, that.id);
	}

	@Override
	public int hashCode() {
		return super.hashCode() * 31 + ObjectUtils.nullSafeHash(documentAsMap, id);
	}

	@Override
	public String toString() {
		return "Document{" + documentAsMap + '}';
	}

}
