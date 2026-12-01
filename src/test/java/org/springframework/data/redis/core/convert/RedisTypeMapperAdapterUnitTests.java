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

import static org.assertj.core.api.Assertions.*;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.data.convert.ConfigurableTypeInformationMapper;
import org.springframework.data.core.TypeInformation;

/**
 * Unit tests for {@link RedisTypeMapperAdapter}.
 *
 * @author Mark Paluch
 */
class RedisTypeMapperAdapterUnitTests {

	@Test
	void roundTripsCustomAlias() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper("_class",
				List.of(new ConfigurableTypeInformationMapper(Map.of(Person.class, "person")))));
		RedisDocument document = RedisDocument.create();

		adapter.writeType(Person.class, document);

		assertThat(document).containsExactly(Map.entry("_class", "person"));
		assertThat(adapter.readType(document)).isEqualTo(TypeInformation.of(Person.class));
	}

	@Test
	void writesAndReadsCustomTypeKey() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper("_custom"));
		RedisDocument document = RedisDocument.create();

		adapter.writeType(TypeInformation.of(Person.class), document);

		assertThat(document).containsExactly(Map.entry("_custom", Person.class.getName()));
		assertThat(adapter.readType(document)).isEqualTo(TypeInformation.of(Person.class));
	}

	@Test
	void writesFullyQualifiedClassNameByDefault() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper());
		RedisDocument document = RedisDocument.create();

		adapter.writeType(Person.class, document);

		assertThat(document).containsExactly(Map.entry("_class", Person.class.getName()));
	}

	@Test
	void readsByteArrayHint() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper());
		RedisDocument document = RedisDocument.create().append("_class", Person.class.getName().getBytes(Bucket.CHARSET));

		assertThat(adapter.readType(document)).isEqualTo(TypeInformation.of(Person.class));
	}

	@Test
	void ignoresNestedTypeKeysOnRootRead() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper());
		RedisDocument document = RedisDocument.create().append("address._class", Address.class.getName());

		assertThat(adapter.readType(document)).isNull();
		assertThat(adapter.readType(document, TypeInformation.of(Person.class)))
				.isEqualTo(TypeInformation.of(Person.class));
	}

	@Test
	void delegatesIsTypeKey() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper("_custom"));

		assertThat(adapter.isTypeKey("_custom")).isTrue();
		assertThat(adapter.isTypeKey("_class")).isFalse();
	}

	@Test
	void returnsNullOrBasicTypeWithoutHint() {

		RedisTypeMapperAdapter adapter = new RedisTypeMapperAdapter(new DefaultRedisTypeMapper());
		RedisDocument document = RedisDocument.create().append("name", "Walter");

		assertThat(adapter.readType(document)).isNull();
		assertThat(adapter.readType(document, TypeInformation.of(Person.class)))
				.isEqualTo(TypeInformation.of(Person.class));
	}

	static class Person {}

	static class Address {}

}
