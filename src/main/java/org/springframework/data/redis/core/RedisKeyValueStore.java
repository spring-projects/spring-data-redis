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

import java.util.List;

import org.jspecify.annotations.Nullable;

import org.springframework.data.keyvalue.core.query.KeyValueQuery;

/**
 * Storage of objects in a specific Redis storage format. Methods are signature-compatible with
 * {@link org.springframework.data.keyvalue.core.KeyValueAdapter} so that a single implementation serves both contracts.
 * <p>
 * The Key/Value store also combines the nature of a query engine.
 *
 * @author Mark Paluch
 * @since 4.3
 * @see org.springframework.data.keyvalue.core.KeyValueAdapter
 */
interface RedisKeyValueStore {

	/**
	 * Store the given {@code item}, replacing a previously stored object with the same {@code id}.
	 *
	 * @param id must not be {@literal null}.
	 * @param item must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @return the stored item.
	 */
	Object put(Object id, Object item, String keyspace);

	/**
	 * @param id must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @return {@literal true} if an object with the given {@code id} is stored in {@code keyspace}.
	 */
	boolean contains(Object id, String keyspace);

	/**
	 * @param id must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @param type must not be {@literal null}.
	 * @return the object stored under {@code id} or {@literal null} if absent.
	 */
	<T> @Nullable T get(Object id, String keyspace, Class<T> type);

	/**
	 * Remove the object stored under {@code id}.
	 *
	 * @param id must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @param type must not be {@literal null}.
	 * @return the removed object or {@literal null} if absent.
	 */
	<T> @Nullable T delete(Object id, String keyspace, Class<T> type);

	/**
	 * @param query must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @param type must not be {@literal null}.
	 * @return objects of {@code keyspace} matching the given {@link KeyValueQuery}.
	 */
	<T> List<T> find(KeyValueQuery<?> query, String keyspace, Class<T> type);

	/**
	 * @param keyspace must not be {@literal null}.
	 * @return the number of objects stored in {@code keyspace}.
	 */
	long count(String keyspace);

	/**
	 * @param query must not be {@literal null}.
	 * @param keyspace must not be {@literal null}.
	 * @return the number of objects of {@code keyspace} matching the criteria of the given {@link KeyValueQuery}.
	 */
	long count(KeyValueQuery<?> query, String keyspace);

	/**
	 * Remove all objects of {@code keyspace}.
	 *
	 * @param keyspace must not be {@literal null}.
	 */
	void deleteAllOf(String keyspace);

	/**
	 * Apply the given {@link PartialUpdate} to the stored object.
	 *
	 * @param update must not be {@literal null}.
	 */
	void update(PartialUpdate<?> update);

}
