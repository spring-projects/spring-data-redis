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

import org.jspecify.annotations.Nullable;

import org.springframework.data.redis.core.convert.RedisDocument;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.util.Assert;

/**
 * Storage-agnostic envelope around a {@link RedisDocument} carrying the metadata required to store it (keyspace,
 * {@link Expiration} and secondary indexes). Type information is part of the document itself.
 *
 * @author Mark Paluch
 * @since 4.3
 */
class RedisEnvelope {

	private final RedisDocument document;

	private @Nullable String keyspace;

	private Expiration expiration = Expiration.persistent();

	/**
	 * Create a new {@code RedisEnvelope} with an empty {@link RedisDocument}.
	 */
	public RedisEnvelope() {
		this(RedisDocument.create());
	}

	/**
	 * Create a new {@code RedisEnvelope} for the given {@link RedisDocument}.
	 *
	 * @param document the document, must not be {@literal null}.
	 */
	public RedisEnvelope(RedisDocument document) {

		Assert.notNull(document, "RedisDocument must not be null");
		this.document = document;
	}

	public RedisDocument getDocument() {
		return document;
	}

	public @Nullable String getKeyspace() {
		return keyspace;
	}

	public void setKeyspace(@Nullable String keyspace) {
		this.keyspace = keyspace;
	}

	/**
	 * @return the expiration, {@link Expiration#persistent()} if the document does not expire.
	 */
	public Expiration getExpiration() {
		return expiration;
	}

	/**
	 * @param expiration the expiration, must not be {@literal null}.
	 */
	public void setExpiration(Expiration expiration) {

		Assert.notNull(expiration, "Expiration must not be null");
		this.expiration = expiration;
	}

	/**
	 * @return {@literal true} if the document expires after a positive amount of time.
	 */
	public boolean expires() {
		return !expiration.isPersistent() && !expiration.isKeepTtl() && expiration.getExpirationTime() > 0;
	}

	@Override
	public String toString() {
		return "RedisEnvelope [key=" + keyspace + ":" + document.getId() + ", document=" + document + "]";
	}

}
