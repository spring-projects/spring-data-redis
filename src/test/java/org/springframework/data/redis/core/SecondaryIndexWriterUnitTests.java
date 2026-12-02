/*
 * Copyright 2015-present the original author or authors.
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

import static java.nio.charset.StandardCharsets.*;
import static org.assertj.core.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.core.convert.converter.Converter;
import org.springframework.core.convert.support.GenericConversionService;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.data.redis.core.convert.GeoIndexedPropertyValue;
import org.springframework.data.redis.core.convert.IndexedData;
import org.springframework.data.redis.core.convert.MappingRedisConverter;
import org.springframework.data.redis.core.convert.SimpleIndexedPropertyValue;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.test.connection.MockRedisConnection;
import org.springframework.util.ObjectUtils;

/**
 * Unit tests for {@link SecondaryIndexWriter}.
 *
 * @author Christoph Strobl
 * @author Rob Winch
 * @author Mark Paluch
 */
class SecondaryIndexWriterUnitTests {

	private static final String KEYSPACE = "persons";
	private static final byte[] KEY_BIN = "key-1".getBytes(UTF_8);
	private final MockRedisConnection connection = MockRedisConnection.create();
	private SecondaryIndexWriter writer;
	private MappingRedisConverter converter;

	@BeforeEach
	void setUp() {

		converter = new MappingRedisConverter(new RedisMappingContext());
		converter.afterPropertiesSet();

		writer = new SecondaryIndexWriter(connection, converter);
	}

	@Test // DATAREDIS-425
	void addKeyToIndexShouldInvokeSaddCorrectly() {

		connection.whenCommand("SADD").thenReturn(1L);

		writer.addKeyToIndex(KEY_BIN, new SimpleIndexedPropertyValue(KEYSPACE, "firstname", "Rand"));

		assertThat(connection).containsOnlyOnce("SADD persons:firstname:Rand key-1")
				.containsOnlyOnce("SADD persons:key-1:idx persons:firstname:Rand");
	}

	@Test // DATAREDIS-425
	void addKeyToIndexShouldThrowErrorWhenIndexedDataIsNull() {
		assertThatIllegalArgumentException().isThrownBy(() -> writer.addKeyToIndex(KEY_BIN, null));
	}

	@Test // DATAREDIS-425
	void removeKeyFromExistingIndexesShouldCheckForExistingIndexesForPath() {

		connection.whenCommand("KEYS *").thenReturnSet();

		writer.removeKeyFromExistingIndexes(KEY_BIN, new StubIndxedData());

		assertThat(connection).containsOnlyOnce("KEYS persons:address\\.city:\\*");
	}

	@Test // DATAREDIS-425
	void removeKeyFromExistingIndexesShouldRemoveKeyFromAllExistingIndexesForPath() {

		connection.whenCommand("KEYS persons:address\\.city:\\*").thenReturnSet("persons:address.city:tear",
				"persons:address.city:caemlyn");
		connection.whenCommand("SREM").thenReturn(1L);

		writer.removeKeyFromExistingIndexes(KEY_BIN, new StubIndxedData());

		assertThat(connection).matches("""
				SREM persons:address\\.city:tear key-1
				SREM persons:address\\.city:caemlyn key-1
				""");
	}

	@Test // DATAREDIS-425
	void removeKeyFromExistingIndexesShouldThrowExecptionForNullIndexedData() {
		assertThatIllegalArgumentException().isThrownBy(() -> writer.removeKeyFromExistingIndexes(KEY_BIN, null));
	}

	@Test // DATAREDIS-425
	void removeAllIndexesShouldDeleteAllIndexKeys() {

		connection.whenCommand("KEYS persons:\\*").thenReturnSet("persons:firstname:rand", "persons:firstname:mat");
		connection.whenCommand("DEL").thenReturn(2L);

		writer.removeAllIndexes(KEYSPACE);

		assertThat(connection).containsOnlyOnce("DEL").containsExactly("DEL persons:firstname:rand persons:firstname:mat");
	}

	@Test // DATAREDIS-425
	void addToIndexShouldThrowDataAccessExceptionWhenAddingDataThatConnotBeConverted() {
		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class).isThrownBy(
				() -> writer.addKeyToIndex(KEY_BIN, new SimpleIndexedPropertyValue(KEYSPACE, "firstname", new DummyObject())));
	}

	@Test // DATAREDIS-425
	void addToIndexShouldUseRegisteredConverterWhenAddingData() {

		connection.whenCommand("SADD").thenReturn(1L);

		DummyObject value = new DummyObject();
		final String identityHexString = ObjectUtils.getIdentityHexString(value);

		((GenericConversionService) converter.getConversionService()).addConverter(new Converter<DummyObject, byte[]>() {

			@Override
			public byte[] convert(DummyObject source) {
				return identityHexString.getBytes(UTF_8);
			}
		});

		writer.addKeyToIndex(KEY_BIN, new SimpleIndexedPropertyValue(KEYSPACE, "firstname", value));

		assertThat(connection).containsOnlyOnce("SADD persons:firstname:" + identityHexString + " key-1");
	}

	@Test // DATAREDIS-512
	void createIndexShouldNotTryToRemoveExistingValues() {

		connection.whenCommand("SADD").thenReturn(1L);

		writer.createIndexes(KEY_BIN, List.of(new SimpleIndexedPropertyValue(KEYSPACE, "firstname", "Rand")));

		assertThat(connection).matches("""
				SADD persons:firstname:Rand key-1
				SADD persons:key-1:idx persons:firstname:Rand""").doesNotContain("SREM");
	}

	@Test // DATAREDIS-512
	void updateIndexShouldRemoveExistingValues() {

		connection.whenCommand("KEYS persons:firstname:\\*").thenReturnSet("persons:firstname:rand");
		connection.whenCommand("SREM").thenReturn(1L);
		connection.whenCommand("SADD").thenReturn(1L);

		writer.updateIndexes(KEY_BIN, List.of(new SimpleIndexedPropertyValue(KEYSPACE, "firstname", "Rand")));

		assertThat(connection).matches("""
				SREM persons:firstname:rand key-1
				SADD persons:firstname:Rand key-1
				SADD persons:key-1:idx persons:firstname:Rand
				""");
	}

	@Test // DATAREDIS-533
	void removeGeoIndexShouldCallGeoRemove() {

		connection.whenCommand("KEYS persons:address:city:\\*").thenReturnSet("persons:location");
		connection.whenCommand("ZREM").thenReturn(1L);

		writer.removeKeyFromExistingIndexes(KEY_BIN, new GeoIndexedPropertyValue(KEYSPACE, "address.city", null));

		assertThat(connection).containsExactly("ZREM persons:location key-1");
	}

	static class StubIndxedData implements IndexedData {

		@Override
		public String getIndexName() {
			return "address.city";
		}

		@Override
		public String getKeyspace() {
			return KEYSPACE;
		}
	}

	private static class DummyObject {

	}
}
