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

import java.util.Map;

import org.jspecify.annotations.Nullable;

import org.springframework.data.core.TypeInformation;

/**
 * {@link RedisDocumentTypeMapper} adapting a {@link RedisTypeMapper} through a temporary {@link Bucket}.
 *
 * @author Mark Paluch
 * @since 4.3
 */
// TODO: Copy per write isn't great.
class RedisTypeMapperAdapter implements RedisDocumentTypeMapper {

	private final RedisTypeMapper delegate;

	RedisTypeMapperAdapter(RedisTypeMapper delegate) {
		this.delegate = delegate;
	}

	@Override
	public boolean isTypeKey(String key) {
		return delegate.isTypeKey(key);
	}

	@Override
	public @Nullable TypeInformation<?> readType(RedisDocument source) {
		return delegate.readType(toBucket(source).getPath());
	}

	@Override
	public <T> TypeInformation<? extends T> readType(RedisDocument source, TypeInformation<T> basicType) {
		return delegate.readType(toBucket(source).getPath(), basicType);
	}

	@Override
	public void writeType(Class<?> type, RedisDocument sink) {

		Bucket bucket = new Bucket();
		delegate.writeType(type, bucket.getPath());
		copyTo(bucket, sink);
	}

	@Override
	public void writeType(TypeInformation<?> type, RedisDocument sink) {

		Bucket bucket = new Bucket();
		delegate.writeType(type, bucket.getPath());
		copyTo(bucket, sink);
	}

	private Bucket toBucket(RedisDocument source) {

		Bucket bucket = new Bucket();

		for (Map.Entry<String, @Nullable Object> entry : source.entrySet()) {

			String key = entry.getKey();
			if (key.indexOf('.') != -1 || !delegate.isTypeKey(key)) {
				continue;
			}

			if (entry.getValue() instanceof String value) {
				bucket.put(key, value.getBytes(Bucket.CHARSET));
			} else if (entry.getValue() instanceof byte[] value) {
				bucket.put(key, value);
			}
		}

		return bucket;
	}

	private static void copyTo(Bucket bucket, RedisDocument sink) {

		for (Map.Entry<String, byte[]> entry : bucket.entrySet()) {
			if (entry.getValue() != null) {
				sink.put(entry.getKey(), new String(entry.getValue(), Bucket.CHARSET));
			}
		}
	}

}
