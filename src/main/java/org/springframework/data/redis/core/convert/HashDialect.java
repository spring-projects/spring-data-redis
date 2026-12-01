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

import org.springframework.data.redis.core.PartialUpdate;

/**
 * Layout of a {@link RedisDocument} within a {@link Bucket}. Identifier, keyspace, time to live and indexes are not
 * part of the layout.
 *
 * @author Mark Paluch
 * @since 4.3
 */
public interface HashDialect {

	/**
	 * Read the {@link Bucket} into a {@link RedisDocument}. The identifier is not part of the bucket and therefore not
	 * part of the document.
	 *
	 * @param type the type the document is read for, used to interpret the layout.
	 * @param source the bucket to read from.
	 * @return the document.
	 */
	RedisDocument read(Class<?> type, Bucket source);

	/**
	 * Write the {@link RedisDocument} into the {@link Bucket}.
	 *
	 * @param source the document to write.
	 * @param sink the bucket to write to.
	 */
	void write(RedisDocument source, Bucket sink);

	/**
	 * Write the values of a {@link PartialUpdate} into the {@link Bucket}. Values must be {@link RedisDocument} values as
	 * produced by {@link MappingRedisConverter#writeUpdate(PartialUpdate)}. {@code DEL} updates are not reflected in the
	 * bucket, use {@link #belongsTo(String, String)} to determine the fields to remove.
	 *
	 * @param source the update to write.
	 * @param sink the bucket to write to.
	 */
	void write(PartialUpdate<?> source, Bucket sink);

	/**
	 * Return whether the bucket {@code field} holds the value or part of the value at the given property {@code path}.
	 *
	 * @param field the bucket field.
	 * @param path the property path.
	 * @return {@literal true} if the field belongs to the path.
	 */
	boolean belongsTo(String field, String path);

}
