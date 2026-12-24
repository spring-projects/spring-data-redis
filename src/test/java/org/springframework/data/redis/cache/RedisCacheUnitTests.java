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

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.springframework.cache.Cache.ValueWrapper;
import org.springframework.data.redis.cache.RedisCacheWriter.TtlFunction;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.connection.SetCondition;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair;

/**
 * Unit tests for {@link RedisCache}.
 *
 * @author John Blum
 * @author Mark Paluch
 * @author Mohit Gupta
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

	@Test // GH-3549
	void getWithValueLoaderComputesTtlWithLoadedValue() {

		Duration nullValueTtl = Duration.ofMinutes(1);
		Duration loadedValueTtl = Duration.ofHours(1);

		RedisConnectionFactory connectionFactory = mock(RedisConnectionFactory.class);
		RedisConnection connection = mock(RedisConnection.class);
		RedisStringCommands stringCommands = mock(RedisStringCommands.class);

		doReturn(connection).when(connectionFactory).getConnection();
		doReturn(stringCommands).when(connection).stringCommands();
		doReturn(null).when(stringCommands).get(any());

		TtlFunction ttlFunction = spy(new TtlFunction() {
			@Override
			public Duration getTimeToLive(Object key, Object value) {
				return value == null ? nullValueTtl : loadedValueTtl;
			}
		});

		RedisCacheConfiguration cacheConfiguration = RedisCacheConfiguration.defaultCacheConfig()
				.entryTtl(ttlFunction);
		RedisCache cache = new RedisCache("TestCache", RedisCacheWriter.nonLockingRedisCacheWriter(connectionFactory),
				cacheConfiguration);

		String result = cache.get("TestKey", () -> "LoadedValue");

		assertThat(result).isEqualTo("LoadedValue");
		verify(ttlFunction).getTimeToLive("TestKey", "LoadedValue");
		verifyNoMoreInteractions(ttlFunction);
		verify(stringCommands).set(any(byte[].class), any(byte[].class), eq(SetCondition.upsert()),
				eq(Expiration.from(loadedValueTtl)));
	}

	@Test // GH-3549
	void getWithValueLoaderComputesTtlWithNullValueWhenAllowed() {

		Duration nullValueTtl = Duration.ofMinutes(1);
		Duration nonNullValueTtl = Duration.ofHours(1);

		RedisConnectionFactory connectionFactory = mock(RedisConnectionFactory.class);
		RedisConnection connection = mock(RedisConnection.class);
		RedisStringCommands stringCommands = mock(RedisStringCommands.class);

		doReturn(connection).when(connectionFactory).getConnection();
		doReturn(stringCommands).when(connection).stringCommands();
		doReturn(null).when(stringCommands).get(any());

		TtlFunction ttlFunction = spy(new TtlFunction() {
			@Override
			public Duration getTimeToLive(Object key, Object value) {
				return value == null ? nullValueTtl : nonNullValueTtl;
			}
		});

		RedisCacheConfiguration cacheConfiguration = RedisCacheConfiguration.defaultCacheConfig()
				.entryTtl(ttlFunction);
		RedisCache cache = new RedisCache("TestCache", RedisCacheWriter.nonLockingRedisCacheWriter(connectionFactory),
				cacheConfiguration);

		Object result = cache.get("TestKey", () -> null);

		assertThat(result).isNull();
		verify(ttlFunction).getTimeToLive("TestKey", null);
		verifyNoMoreInteractions(ttlFunction);
		verify(stringCommands).set(any(byte[].class), any(byte[].class), eq(SetCondition.upsert()),
				eq(Expiration.from(nullValueTtl)));
	}

	@Test // GH-3549
	void getWithValueLoaderDoesNotInvokeTtlFunctionOnCacheHitWhenTimeToIdleDisabled() {

		RedisCacheConfiguration cacheConfiguration = RedisCacheConfiguration.defaultCacheConfig()
				.serializeValuesWith(SerializationPair.byteArray());
		byte[] cachedBytes = "CachedValue".getBytes();

		RedisCacheWriter mockCacheWriter = mock(RedisCacheWriter.class);
		doCallRealMethod().when(mockCacheWriter).get(anyString(), any(), any(), any(), any());
		doReturn(cachedBytes).when(mockCacheWriter).get(anyString(), any());

		AtomicBoolean ttlInvoked = new AtomicBoolean(false);
		RedisCache cache = new RedisCache("TestCache", mockCacheWriter, cacheConfiguration.entryTtl((key, value) -> {
			ttlInvoked.set(true);
			return Duration.ofMinutes(5);
		}));

		byte[] result = cache.get("TestKey", () -> "LoadedValue".getBytes());

		assertThat(result).isEqualTo(cachedBytes);
		assertThat(ttlInvoked).isFalse();
	}

	@Test // GH-3549
	void getWithValueLoaderWithTimeToIdleEnabledUsesReadTtlOnHitAndLoadedValueTtlOnMiss() {

		Duration readTtl = Duration.ofMinutes(1);
		Duration writeTtl = Duration.ofHours(1);
		byte[] cachedBytes = "CachedValue".getBytes();

		RedisConnectionFactory connectionFactory = mock(RedisConnectionFactory.class);
		RedisConnection connection = mock(RedisConnection.class);
		RedisStringCommands stringCommands = mock(RedisStringCommands.class);

		doReturn(connection).when(connectionFactory).getConnection();
		doReturn(stringCommands).when(connection).stringCommands();
		doReturn(null).doReturn(cachedBytes).when(stringCommands).getEx(any(), any());

		TtlFunction ttlFunction = spy(new TtlFunction() {
			@Override
			public Duration getTimeToLive(Object key, Object value) {
				return value == null ? readTtl : writeTtl;
			}
		});

		RedisCacheConfiguration cacheConfiguration = RedisCacheConfiguration.defaultCacheConfig()
				.serializeValuesWith(SerializationPair.byteArray()).entryTtl(ttlFunction).enableTimeToIdle();
		RedisCache cache = new RedisCache("TestCache", RedisCacheWriter.nonLockingRedisCacheWriter(connectionFactory),
				cacheConfiguration);

		byte[] missResult = cache.get("TestKey", () -> "LoadedValue".getBytes());
		byte[] hitResult = cache.get("TestKey", () -> "ShouldNotLoad".getBytes());

		assertThat(missResult).isEqualTo("LoadedValue".getBytes());
		assertThat(hitResult).isEqualTo(cachedBytes);
		verify(stringCommands).set(any(byte[].class), eq("LoadedValue".getBytes()), eq(SetCondition.upsert()),
				eq(Expiration.from(writeTtl)));
		verify(stringCommands, times(2)).getEx(any(byte[].class), eq(Expiration.from(readTtl)));
	}

	private <T> CompletableFuture<T> usingCompletedFuture(T value) {
		return CompletableFuture.completedFuture(value);
	}
}
