/*
 * Copyright 2017-present the original author or authors.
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
 *  limitations under the License.
 */
package org.springframework.data.redis.cache;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.springframework.cache.Cache.ValueWrapper;
import org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair;
import org.springframework.data.redis.serializer.RedisSerializer;

/**
 * Unit tests for {@link RedisCache}.
 *
 * @author John Blum
 * @author Mark Paluch
 * @author Dian Fu
 */
class RedisCacheUnitTests {

	@Test // GH-2650
	void cacheRetrieveValueCallsCacheWriterRetrieveCorrectly() throws Exception {

		RedisCacheWriter mockCacheWriter = mock(RedisCacheWriter.class);

		doReturn(true).when(mockCacheWriter).supportsAsyncRetrieve();
		doReturn(usingCompletedFuture("TEST".getBytes())).when(mockCacheWriter).retrieve(anyString(), any(byte[].class));

		RedisCacheConfiguration cacheConfiguration = RedisCacheConfiguration.defaultCacheConfig()
				.serializeValuesWith(SerializationPair.byteArray());

		RedisCache cache = new RedisCache("TestCache", mockCacheWriter, cacheConfiguration);

		CompletableFuture<ValueWrapper> value = cache.retrieve("TestKey");

		assertThat(value).isNotNull();
		assertThat(new String((byte[]) value.get().get())).isEqualTo("TEST");

		verify(mockCacheWriter, times(1)).retrieve(eq("TestCache"), isA(byte[].class));
		verify(mockCacheWriter).supportsAsyncRetrieve();
		verifyNoMoreInteractions(mockCacheWriter);
	}

	@Test // GH-3553
	void retrieveUsesLoadedValueForTimeToLive() {

		RedisCacheWriter writer = mock(RedisCacheWriter.class);
		doReturn(true).when(writer).supportsAsyncRetrieve();
		doReturn(usingCompletedFuture(null)).when(writer).retrieve(anyString(), any(byte[].class));
		CompletableFuture<Void> stored = new CompletableFuture<>();
		doReturn(stored).when(writer).store(anyString(), any(byte[].class), any(byte[].class), nullable(Duration.class));

		Duration missing = Duration.ofSeconds(10);
		Duration present = Duration.ofHours(1);
		RedisCacheWriter.TtlFunction ttl = mock(RedisCacheWriter.TtlFunction.class);
		when(ttl.getTimeToLive("missing", null)).thenReturn(missing);
		when(ttl.getTimeToLive("present", "book")).thenReturn(present);
		RedisCacheConfiguration configuration = RedisCacheConfiguration.defaultCacheConfig().entryTtl(ttl);
		RedisCache cache = new RedisCache("TestCache", writer, configuration);

		CompletableFuture<String> result = cache.retrieve("missing", () -> usingCompletedFuture(null));
		assertThat(result).isNotDone();
		stored.complete(null);
		assertThat(result).isCompletedWithValue(null);
		assertThat(cache.retrieve("present", () -> usingCompletedFuture("book"))).isCompletedWithValue("book");

		verify(writer).store(eq("TestCache"), eq("TestCache::missing".getBytes(StandardCharsets.UTF_8)),
				eq(RedisCache.BINARY_NULL_VALUE), eq(missing));
		verify(writer).store(eq("TestCache"), eq("TestCache::present".getBytes(StandardCharsets.UTF_8)),
				eq(RedisSerializer.java().serialize("book")), eq(present));
	}

	private <T> CompletableFuture<T> usingCompletedFuture(T value) {
		return CompletableFuture.completedFuture(value);
	}
}
