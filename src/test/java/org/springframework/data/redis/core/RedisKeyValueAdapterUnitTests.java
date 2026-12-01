/*
 * Copyright 2016-present the original author or authors.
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

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import org.springframework.data.annotation.Id;
import org.springframework.data.redis.connection.DataType;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.jedis.JedisConnectionFactory;
import org.springframework.data.redis.core.RedisKeyValueAdapter.EnableKeyspaceEvents;
import org.springframework.data.redis.core.convert.Bucket;
import org.springframework.data.redis.core.convert.KeyspaceConfiguration;
import org.springframework.data.redis.core.convert.MappingConfiguration;
import org.springframework.data.redis.core.convert.RedisData;
import org.springframework.data.redis.core.convert.SimpleIndexedPropertyValue;
import org.springframework.data.redis.core.index.IndexConfiguration;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.test.connection.MockRedisConnection;

/**
 * Unit tests for {@link RedisKeyValueAdapter}.
 *
 * @author Christoph Strobl
 * @author Mark Paluch
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RedisKeyValueAdapterUnitTests {

	private RedisKeyValueAdapter adapter;
	private RedisTemplate<?, ?> template;
	private RedisMappingContext context;
	@Mock JedisConnectionFactory jedisConnectionFactoryMock;
	@Mock RedisConnection redisConnectionMock;

	@BeforeEach
	void setUp() throws Exception {

		template = new RedisTemplate<>();
		template.setConnectionFactory(jedisConnectionFactoryMock);
		template.afterPropertiesSet();

		doAnswer(it -> {

			SubscriptionListener listener = it.getArgument(0);
			listener.onChannelSubscribed(it.getArgument(1), 0);

			return null;
		}).when(redisConnectionMock).subscribe(any(), any());

		doAnswer(it -> {

			SubscriptionListener listener = it.getArgument(0);
			listener.onPatternSubscribed(it.getArgument(1), 0);

			return null;
		}).when(redisConnectionMock).pSubscribe(any(), any());

		when(jedisConnectionFactoryMock.getConnection()).thenReturn(redisConnectionMock);

		Properties keyspaceEventsConfig = new Properties();
		keyspaceEventsConfig.put("notify-keyspace-events", "KEA");

		when(redisConnectionMock.getConfig("notify-keyspace-events")).thenReturn(keyspaceEventsConfig);

		context = new RedisMappingContext(new MappingConfiguration(new IndexConfiguration(), new KeyspaceConfiguration()));
		context.afterPropertiesSet();

		adapter = new RedisKeyValueAdapter(template, context);
		adapter.afterPropertiesSet();
		adapter.start();
	}

	@AfterEach
	void tearDown() throws Exception {
		adapter.destroy();
	}

	@Test // DATAREDIS-507
	void destroyShouldNotDestroyConnectionFactory() throws Exception {

		adapter.destroy();

		verify(jedisConnectionFactoryMock, never()).destroy();
	}

	@Test // DATAREDIS-491
	void shouldInitKeyExpirationListenerOnStartup() throws Exception {

		adapter.destroy();

		adapter = new RedisKeyValueAdapter(template, context);
		adapter.setEnableKeyspaceEvents(EnableKeyspaceEvents.ON_STARTUP);
		adapter.afterPropertiesSet();
		adapter.start();

		assertThat(adapter.getExpirations().getExpirationListener()).isNotNull();
	}

	@Test // GH-2957
	void adapterShouldBeRestartable() throws Exception {

		adapter.destroy();

		adapter = new RedisKeyValueAdapter(template, context);
		adapter.setEnableKeyspaceEvents(EnableKeyspaceEvents.ON_STARTUP);
		adapter.afterPropertiesSet();
		adapter.start();
		adapter.stop();

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();

		adapter.start();
		assertThat(adapter.getExpirations().getExpirationListener()).isNotNull();
	}

	@Test // DATAREDIS-491
	void shouldInitKeyExpirationListenerOnFirstPutWithTtl() throws Exception {

		adapter.destroy();

		adapter = new RedisKeyValueAdapter(template, context);
		adapter.setEnableKeyspaceEvents(EnableKeyspaceEvents.ON_DEMAND);
		adapter.afterPropertiesSet();

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();

		adapter.put("should-NOT-start-listener", new WithoutTimeToLive(), "keyspace");

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();

		adapter.put("should-start-listener", new WithTimeToLive(), "keyspace");

		assertThat(adapter.getExpirations().getExpirationListener()).isNotNull();
	}

	@Test // DATAREDIS-491
	void shouldNeverInitKeyExpirationListener() throws Exception {

		adapter.destroy();

		adapter = new RedisKeyValueAdapter(template, context);
		adapter.afterPropertiesSet();

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();

		adapter.put("should-NOT-start-listener", new WithoutTimeToLive(), "keyspace");

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();

		adapter.put("should-start-listener", new WithTimeToLive(), "keyspace");

		assertThat(adapter.getExpirations().getExpirationListener()).isNull();
	}

	@Nested
	class Put {

		final MockRedisConnection connection = MockRedisConnection.create();
		final RedisData person = new RedisData(Bucket.newBucketFromStringMap(Map.of("firstname", "rand")));

		@BeforeEach
		void setUp() {

			when(jedisConnectionFactoryMock.getConnection()).thenReturn(connection);
			person.setKeyspace("persons");
			person.addIndexedData(new SimpleIndexedPropertyValue("persons", "firstname", "rand"));
			connection.whenCommand("HMSET persons:1 firstname rand").thenReturn(null);
			connection.whenCommand("SADD").thenReturn(1L);
		}

		@Test // DATAREDIS-512, DATAREDIS-530
		void removesOldIndexEntryOnUpdate() {

			connection.whenCommand("DEL persons:1").thenReturn(1L);
			connection.whenCommand("SMEMBERS persons:1:idx").thenReturnSet("persons:firstname:mat");
			connection.whenCommand("TYPE persons:firstname:mat").thenReturn(DataType.SET);
			connection.whenCommand("SREM persons:firstname:mat 1").thenReturn(1L);
			connection.whenCommand("DEL persons:1:idx").thenReturn(1L);

			adapter.put("1", person, "persons");

			assertThat(connection).containsOnlyOnce("SREM persons:firstname:mat 1");
		}

		@Test // DATAREDIS-512
		void skipsIndexRemovalOnInsert() {

			connection.whenCommand("DEL persons:1").thenReturn(0L);

			adapter.put("1", person, "persons");

			assertThat(connection).doesNotContain("SREM");
		}
	}

	static class WithoutTimeToLive {
		@Id String id;
	}

	@RedisHash(timeToLive = 10)
	static class WithTimeToLive {
		@Id String id;
	}
}
