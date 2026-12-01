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
import static org.springframework.data.redis.core.convert.ConversionTestEntities.*;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.test.util.RedisTestData;

/**
 * Unit tests for {@link RedisDocument}.
 *
 * @author Mark Paluch
 */
class RedisDocumentUnitTests {

	@Test
	void shouldRetainInsertionOrder() {

		RedisDocument document = RedisDocument.create();
		document.put("lastname", "White");
		document.put("age", 42);
		document.put("active", true);

		assertThat(document.keySet()).containsExactly("lastname", "age", "active");
	}

	@Test
	void shouldHoldNestedDocumentsAndLists() {

		RedisDocument address = RedisDocument.create();
		address.put("city", "Albuquerque");

		RedisDocument document = RedisDocument.create();
		document.put("address", address);
		document.put("nicknames", List.of("Heisenberg"));

		assertThat(document).containsEntry("address", address).containsEntry("nicknames", List.of("Heisenberg"));
	}

	@Test
	void shouldAcceptStoreNeutralValues() {

		RedisDocument document = RedisDocument.create();
		document.put("string", "foo");
		document.put("long", 42L);
		document.put("decimal", new BigDecimal("1.5"));
		document.put("bool", false);
		document.put("bytes", new byte[] { 1 });
		document.put("list", List.of("a", 1, RedisDocument.create()));

		assertThat(document).hasSize(6);
	}

	@Test
	void shouldRemoveThroughViews() {

		RedisDocument document = RedisDocument.create();
		document.put("a", "1");
		document.put("b", "2");

		document.keySet().remove("a");
		document.values().remove("2");

		assertThat(document).isEmpty();
	}

	@Test
	void shouldReturnNestedDocumentAndList() {

		RedisDocument address = RedisDocument.create().append("city", "Albuquerque");
		RedisDocument document = RedisDocument.create().append("address", address).append("nicknames",
				List.of("Heisenberg"));

		assertThat(document.getDocument("address")).isSameAs(address);
		assertThat(document.getList("nicknames")).containsExactly("Heisenberg");
		assertThat(document.getDocument("missing")).isNull();
		assertThat(document.getList("missing")).isNull();
	}

	@Test
	void shouldRejectShapeMismatch() {

		RedisDocument document = RedisDocument.create().append("city", "Albuquerque");

		assertThatExceptionOfType(ClassCastException.class).isThrownBy(() -> document.getDocument("city"))
				.withMessageContaining("city").withMessageContaining(String.class.getName());
		assertThatExceptionOfType(ClassCastException.class).isThrownBy(() -> document.getList("city"));
	}

	@Test
	void shouldExpressHashPathsWrittenByMappingRedisConverter() {

		Person coworker = new Person();
		coworker.firstname = "mat";

		Person rand = new Person();
		rand.firstname = "rand";
		rand.age = 24;
		rand.nicknames = List.of("dragon reborn");
		rand.address = new Address();
		rand.address.city = "Emond's Field";
		rand.coworkers = List.of(coworker);

		MappingRedisConverter converter = new MappingRedisConverter(new RedisMappingContext());
		converter.afterPropertiesSet();
		RedisData expected = new RedisData();
		converter.write(rand, expected);

		RedisDocument document = RedisDocument.create();
		document.append("_class", Person.class.getName()) //
				.append("firstname", "rand") //
				.append("age", 24) //
				.append("nicknames", List.of("dragon reborn")) //
				.append("address", RedisDocument.create().append("city", "Emond's Field")) //
				.append("coworkers", List.of(RedisDocument.create().append("firstname", "mat")));

		assertThat(pathsOf("", document)).containsExactlyInAnyOrderElementsOf(expected.getBucket().keySet());
		assertThat(RedisTestData.from(expected)).containsEntry("_class", Person.class.getName());
	}

	/**
	 * Flatten {@code value} into the property paths {@link MappingRedisConverter} uses as hash fields.
	 */
	private static List<String> pathsOf(String path, Object value) {

		String prefix = path.isEmpty() ? "" : path + ".";
		List<String> paths = new ArrayList<>();

		if (value instanceof RedisDocument document) {

			document.forEach((key, nested) -> paths.addAll(pathsOf(prefix + key, nested)));
		} else if (value instanceof List<?> list) {

			for (int i = 0; i < list.size(); i++) {
				paths.addAll(pathsOf(prefix + "[" + i + "]", list.get(i)));
			}
		} else {
			paths.add(path);
		}

		return paths;
	}

}
