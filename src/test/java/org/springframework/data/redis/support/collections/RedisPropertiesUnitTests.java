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
package org.springframework.data.redis.support.collections;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.data.redis.core.BoundHashOperations;

/**
 * Unit tests for {@link RedisProperties}.
 *
 * @author Dongyeon Min
 */
@ExtendWith(MockitoExtension.class)
class RedisPropertiesUnitTests {

	@Mock BoundHashOperations<String, String, String> operationsMock;

	@Test
	void getPropertyShouldReturnValueStoredInRedis() {

		when(operationsMock.get("foo")).thenReturn("bar");

		RedisProperties properties = new RedisProperties(operationsMock);

		assertThat(properties.getProperty("foo")).isEqualTo("bar");
		assertThat(properties.getProperty("foo", "default")).isEqualTo("bar");
	}

	@Test
	void getPropertyShouldPreferValueStoredInRedisOverDefaults() {

		Properties defaults = new Properties();
		defaults.setProperty("foo", "default");

		when(operationsMock.get("foo")).thenReturn("bar");

		RedisProperties properties = new RedisProperties(defaults, operationsMock);

		assertThat(properties.getProperty("foo")).isEqualTo("bar");
	}

	@Test
	void getPropertyShouldFallBackToDefaults() {

		Properties defaults = new Properties();
		defaults.setProperty("foo", "default");

		RedisProperties properties = new RedisProperties(defaults, operationsMock);

		assertThat(properties.getProperty("foo")).isEqualTo("default");
		assertThat(properties.getProperty("missing")).isNull();
	}
}
