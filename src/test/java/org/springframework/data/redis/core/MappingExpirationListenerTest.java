/*
 * Copyright 2024-present the original author or authors.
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
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import org.springframework.data.keyvalue.core.KeyValueAdapter;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.core.RedisKeyValueExpirations.MappingExpirationListener;
import org.springframework.data.redis.core.convert.MappingRedisConverter;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/**
 * @author Lucian Torje
 * @author Christoph Strobl
 * @author Mark Paluch
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class MappingExpirationListenerTest {

	@Mock private RedisMessageListenerContainer listenerContainer;
	@Mock private Message message;
	@Mock private ExpiringAdapter adapter;

	private final List<Object> events = new ArrayList<>();
	private MappingExpirationListener listener;

	@BeforeEach
	void setUp() {

		MappingRedisConverter converter = new MappingRedisConverter(new RedisMappingContext());
		converter.afterPropertiesSet();

		listener = new MappingExpirationListener(listenerContainer, keyspace -> adapter, converter.getConversionService());
		listener.setApplicationEventPublisher(events::add);
	}

	@Test // GH-2954
	void testOnNonKeyExpiration() {

		when(message.getBody()).thenReturn("testKey".getBytes());

		listener.onMessage(message, null);

		verify(adapter, never()).handleExpired(any(), any());
		assertThat(events).isEmpty();
	}

	@Test // GH-2954
	void testOnValidKeyExpirationWithoutShadowCopy() {

		when(message.getBody()).thenReturn("abc:testKey".getBytes());

		listener.onMessage(message, null);

		verify(adapter).handleExpired("abc", "testKey");
		assertThat(events).hasSize(1);
		RedisKeyExpiredEvent<?> event = (RedisKeyExpiredEvent<?>) events.get(0);
		assertThat(event.getKeyspace()).isEqualTo("abc");
		assertThat(event.getId()).isEqualTo("testKey".getBytes());
		assertThat(event.getValue()).isNull();
	}

	@Test // GH-2954
	void testOnValidKeyExpirationWithShadowCopy() {

		Object expired = new Object();
		when(message.getBody()).thenReturn("abc:testKey".getBytes());
		when(adapter.handleExpired("abc", "testKey")).thenReturn(expired);

		listener.onMessage(message, null);

		assertThat(events).hasSize(1);
		RedisKeyExpiredEvent<?> event = (RedisKeyExpiredEvent<?>) events.get(0);
		assertThat(event.getKeyspace()).isEqualTo("abc");
		assertThat(event.getId()).isEqualTo("testKey".getBytes());
		assertThat(event.getValue()).isSameAs(expired);
	}

	interface ExpiringAdapter extends KeyValueAdapter, ExpiredObjectHandler {}

}
