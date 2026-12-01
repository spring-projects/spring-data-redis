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
import static org.mockito.Mockito.*;
import static org.springframework.data.redis.core.convert.ConversionTestEntities.*;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.stream.Stream;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.core.convert.converter.Converter;
import org.springframework.data.convert.ReadingConverter;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.redis.core.mapping.RedisMappingContext;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.test.util.RedisDocumentTestData;
import org.springframework.util.StringUtils;

import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Unit tests for {@link MappingRedisConverter} reading and writing {@link RedisDocument}. Duplicate of
 * {@link MappingRedisConverterUnitTests} without identifier, time to live, keyspace, index and {@code PartialUpdate}
 * tests as these are not represented in {@link RedisDocument}.
 *
 * @author Christoph Strobl
 * @author Greg Turnquist
 * @author Mark Paluch
 * @author Golam Mazid Sajib
 * @author John Blum
 */
@ExtendWith(MockitoExtension.class)
class MappingRedisConverterDocumentUnitTests {

	@Mock ReferenceResolver resolverMock;
	private MappingRedisConverter converter;
	private Person rand;

	@BeforeEach
	void setUp() {

		converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		converter.afterPropertiesSet();

		rand = new Person();
	}

	@Test // DATAREDIS-425
	void writeAppendsTypeHintForRootCorrectly() {
		assertThat(write(rand)).containingTypeHint("_class", Person.class);
	}

	@Test // DATAREDIS-543
	void writeSkipsTypeHintIfConfigured() {

		converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		converter.afterPropertiesSet();

		assertThat(write(rand)).containingTypeHint("_class", Person.class);
	}

	@Test // DATAREDIS-425
	void writeAppendsKeyCorrectly() {

		rand.id = "1";

		assertThat(write(rand)).containsEntry("id", "1");
	}

	@Test // DATAREDIS-425
	void writeAppendsKeyCorrectlyWhenThereIsAnAdditionalIdFieldInNestedElement() {

		AddressWithId address = new AddressWithId();
		address.id = "tear";
		address.city = "Tear";

		rand.id = "1";
		rand.address = address;

		RedisDocumentTestData data = write(rand);

		assertThat(data).containsEntry("id", "1");
		assertThat(data).containsEntry("address.id", "tear");
	}

	@Test // DATAREDIS-425
	void writeDoesNotAppendPropertiesWithNullValues() {

		rand.firstname = "rand";

		assertThat(write(rand)).without("lastname");
	}

	@Test // DATAREDIS-425
	void writeDoesNotAppendPropertiesWithEmptyCollections() {

		rand.firstname = "rand";

		assertThat(write(rand)).without("nicknames");
	}

	@Test // DATAREDIS-425
	void writeAppendsSimpleRootPropertyCorrectly() {

		rand.firstname = "nynaeve";

		assertThat(write(rand)).containsEntry("firstname", "nynaeve");
	}

	@Test // DATAREDIS-425
	void writeAppendsListOfSimplePropertiesCorrectly() {

		rand.nicknames = Arrays.asList("dragon reborn", "lews therin");

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("nicknames.[0]", "dragon reborn").containsEntry("nicknames.[1]", "lews therin");
	}

	@Test // DATAREDIS-425
	void writeAppendsComplexObjectCorrectly() {

		Address address = new Address();
		address.city = "two rivers";
		address.country = "andora";
		rand.address = address;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("address.city", "two rivers").containsEntry("address.country", "andora");
	}

	@Test // DATAREDIS-425
	void writeAppendsListOfComplexObjectsCorrectly() {

		Person mat = new Person();
		mat.firstname = "mat";
		mat.nicknames = Collections.singletonList("prince of the ravens");

		Person perrin = new Person();
		perrin.firstname = "perrin";
		perrin.address = new Address();
		perrin.address.city = "two rivers";

		rand.coworkers = Arrays.asList(mat, perrin);
		rand.id = UUID.randomUUID().toString();
		rand.firstname = "rand";

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("coworkers.[0].firstname", "mat") //
				.containsEntry("coworkers.[0].nicknames.[0]", "prince of the ravens") //
				.containsEntry("coworkers.[1].firstname", "perrin") //
				.containsEntry("coworkers.[1].address.city", "two rivers");
	}

	@Test // DATAREDIS-425
	void writeDoesNotAddTypeInformationCorrectlyForMatchingTypes() {

		Address address = new Address();
		address.city = "two rivers";

		rand.address = address;

		RedisDocumentTestData target = write(rand);

		assertThat(target).without("address._class");
	}

	@Test // DATAREDIS-425, DATAREDIS-543
	void writeAddsTypeInformationCorrectlyForNonMatchingTypes() {

		AddressWithPostcode address = new AddressWithPostcode();
		address.city = "two rivers";
		address.postcode = "1234";

		rand.address = address;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("address._class", "with-post-code");
	}

	@Test // DATAREDIS-425
	void readConsidersTypeInformationCorrectlyForNonMatchingTypes() {

		RedisDocument document = RedisDocument.create().append("address", RedisDocument.create() //
				.append("_class", AddressWithPostcode.class.getName()) //
				.append("postcode", "1234"));

		Person target = read(Person.class, document);

		assertThat(target.address).isInstanceOf(AddressWithPostcode.class);
	}

	@Test // DATAREDIS-544
	void readEntityViaConstructor() {

		RedisDocument document = RedisDocument.create() //
				.append("id", "bart") //
				.append("firstname", "Bart") //
				.append("lastname", "Simpson") //
				.append("father", RedisDocument.create() //
						.append("id", "homer") //
						.append("firstname", "Homer") //
						.append("lastname", "Simpson"));

		RecursiveConstructorPerson target = read(RecursiveConstructorPerson.class, document);

		assertThat(target.id).isEqualTo("bart");
		assertThat(target.firstname).isEqualTo("Bart");
		assertThat(target.lastname).isEqualTo("Simpson");
		assertThat(target.father).isNotNull();
		assertThat(target.father.id).isEqualTo("homer");
		assertThat(target.father.firstname).isEqualTo("Homer");
		assertThat(target.father.lastname).isEqualTo("Simpson");
		assertThat(target.father.father).isNull();
	}

	@Test // DATAREDIS-425
	void writeAddsTypeInformationCorrectlyForNonMatchingTypesInCollections() {

		Person mat = new TaVeren();
		mat.firstname = "mat";

		rand.coworkers = Collections.singletonList(mat);

		RedisDocumentTestData target = write(rand);

		assertThat(target).containingTypeHint("coworkers.[0]._class", TaVeren.class);
	}

	@Test // DATAREDIS-425
	void readConvertsSimplePropertiesCorrectly() {

		RedisDocument document = RedisDocument.create().append("firstname", "rand");

		assertThat(read(Person.class, document).firstname).isEqualTo("rand");
	}

	@Test // DATAREDIS-425
	void readConvertsListOfSimplePropertiesCorrectly() {

		RedisDocument document = RedisDocument.create().append("nicknames", List.of("dragon reborn", "lews therin"));

		assertThat(read(Person.class, document).nicknames).containsExactly("dragon reborn", "lews therin");
	}

	@Test // DATAREDIS-425
	void readComplexPropertyCorrectly() {

		RedisDocument document = RedisDocument.create().append("address", RedisDocument.create() //
				.append("city", "two rivers") //
				.append("country", "andor"));

		Person target = read(Person.class, document);

		assertThat(target.address).isNotNull();
		assertThat(target.address.city).isEqualTo("two rivers");
		assertThat(target.address.country).isEqualTo("andor");
	}

	@Test // DATAREDIS-425
	void readListComplexPropertyCorrectly() {

		RedisDocument document = RedisDocument.create().append("coworkers", List.of( //
				RedisDocument.create().append("firstname", "mat") //
						.append("nicknames", List.of("prince of the ravens", "gambler")), //
				RedisDocument.create().append("firstname", "perrin") //
						.append("address", RedisDocument.create().append("city", "two rivers"))));

		Person target = read(Person.class, document);

		assertThat(target.coworkers).isNotNull();
		assertThat(target.coworkers.get(0).firstname).isEqualTo("mat");
		assertThat(target.coworkers.get(0).nicknames).isNotNull();
		assertThat(target.coworkers.get(0).nicknames.get(0)).isEqualTo("prince of the ravens");
		assertThat(target.coworkers.get(0).nicknames.get(1)).isEqualTo("gambler");

		assertThat(target.coworkers.get(1).firstname).isEqualTo("perrin");
		assertThat(target.coworkers.get(1).address.city).isEqualTo("two rivers");
	}

	@Test // DATAREDIS-425
	void readListComplexPropertyCorrectlyAndConsidersTypeInformation() {

		RedisDocument document = RedisDocument.create().append("coworkers", List.of(RedisDocument.create() //
				.append("_class", TaVeren.class.getName()) //
				.append("firstname", "mat")));

		Person target = read(Person.class, document);

		assertThat(target.coworkers).isNotNull();
		assertThat(target.coworkers.get(0)).isInstanceOf(TaVeren.class);
		assertThat(target.coworkers.get(0).firstname).isEqualTo("mat");
	}

	@Test // DATAREDIS-425
	void writeAppendsMapWithSimpleKeyCorrectly() {

		Map<String, String> map = new LinkedHashMap<>();
		map.put("hair-color", "red");
		map.put("eye-color", "grey");

		rand.physicalAttributes = map;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("physicalAttributes.[hair-color]", "red") //
				.containsEntry("physicalAttributes.[eye-color]", "grey");
	}

	@Test // DATAREDIS-425
	void writeAppendsMapWithSimpleKeyOnNestedObjectCorrectly() {

		Map<String, String> map = new LinkedHashMap<>();
		map.put("hair-color", "red");
		map.put("eye-color", "grey");

		rand.coworkers = new ArrayList<>();
		rand.coworkers.add(new Person());
		rand.coworkers.get(0).physicalAttributes = map;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("coworkers.[0].physicalAttributes.[hair-color]", "red") //
				.containsEntry("coworkers.[0].physicalAttributes.[eye-color]", "grey");
	}

	@Test // DATAREDIS-425
	void readSimpleMapValuesCorrectly() {

		RedisDocument document = RedisDocument.create().append("physicalAttributes",
				Map.of("hair-color", "red", "eye-color", "grey"));

		Person target = read(Person.class, document);

		assertThat(target.physicalAttributes).isNotNull();
		assertThat(target.physicalAttributes.get("hair-color")).isEqualTo("red");
		assertThat(target.physicalAttributes.get("eye-color")).isEqualTo("grey");
	}

	@Test // DATAREDIS-768
	void readSimpleIntegerMapValuesCorrectly() {

		RedisDocument document = RedisDocument.create().append("integerMapKeyMapping", Map.of("1", "2", "3", "4"));

		TypeWithMaps target = read(TypeWithMaps.class, document);

		assertThat(target.integerMapKeyMapping).isNotNull();
		assertThat(target.integerMapKeyMapping.get(1)).isEqualTo(2);
		assertThat(target.integerMapKeyMapping.get(3)).isEqualTo(4);
	}

	@Test // DATAREDIS-768
	void readMapWithDecimalMapKeyCorrectly() {

		RedisDocument document = RedisDocument.create().append("decimalMapKeyMapping", Map.of("1.7", "2", "3.1", "4"));

		TypeWithMaps target = read(TypeWithMaps.class, document);

		assertThat(target.decimalMapKeyMapping).isNotNull();
		assertThat(target.decimalMapKeyMapping.get(1.7D)).isEqualTo("2");
		assertThat(target.decimalMapKeyMapping.get(3.1D)).isEqualTo("4");
	}

	@Test // DATAREDIS-768
	void writeMapWithDecimalMapKeyCorrectly() {

		TypeWithMaps source = new TypeWithMaps();
		source.decimalMapKeyMapping = new LinkedHashMap<>();
		source.decimalMapKeyMapping.put(1.7D, "2");
		source.decimalMapKeyMapping.put(3.1D, "4");

		RedisDocumentTestData target = write(source);

		assertThat(target).containsEntry("decimalMapKeyMapping.[1.7]", "2") //
				.containsEntry("decimalMapKeyMapping.[3.1]", "4");
	}

	@Test // DATAREDIS-768
	void readMapWithDateMapKeyCorrectly() {

		Date judgmentDay = Date.from(Instant.parse("1979-08-29T12:00:00Z"));

		RedisDocument document = RedisDocument.create().append("dateMapKeyMapping",
				Map.of("" + judgmentDay.getTime(), "skynet"));

		TypeWithMaps target = read(TypeWithMaps.class, document);

		assertThat(target.dateMapKeyMapping).isNotNull();
		assertThat(target.dateMapKeyMapping.get(judgmentDay)).isEqualTo("skynet");
	}

	@Test // DATAREDIS-768
	void writeMapWithDateMapKeyCorrectly() {

		Date judgmentDay = Date.from(Instant.parse("1979-08-29T12:00:00Z"));

		TypeWithMaps source = new TypeWithMaps();
		source.dateMapKeyMapping = Collections.singletonMap(judgmentDay, "skynet");

		assertThat(write(source)).containsEntry("dateMapKeyMapping.[" + judgmentDay.getTime() + "]", "skynet");
	}

	@Test // DATAREDIS-425
	void writeAppendsMapWithComplexObjectsCorrectly() {

		Map<String, Person> map = new LinkedHashMap<>();
		Person janduin = new Person();
		janduin.firstname = "janduin";
		map.put("father", janduin);
		Person tam = new Person();
		tam.firstname = "tam";
		map.put("step-father", tam);

		rand.relatives = map;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("relatives.[father].firstname", "janduin") //
				.containsEntry("relatives.[step-father].firstname", "tam");
	}

	@Test // DATAREDIS-425
	void readMapWithComplexObjectsCorrectly() {

		RedisDocument document = RedisDocument.create().append("relatives",
				Map.of("father", RedisDocument.create().append("firstname", "janduin"), //
						"step-father", RedisDocument.create().append("firstname", "tam")));

		Person target = read(Person.class, document);

		assertThat(target.relatives).isNotNull();
		assertThat(target.relatives.get("father")).isNotNull();
		assertThat(target.relatives.get("father").firstname).isEqualTo("janduin");
		assertThat(target.relatives.get("step-father")).isNotNull();
		assertThat(target.relatives.get("step-father").firstname).isEqualTo("tam");
	}

	@Test // DATAREDIS-768
	void readMapWithIntegerKeysAndComplexObjectsCorrectly() {

		RedisDocument document = RedisDocument.create().append("favoredRelatives",
				Map.of("1", RedisDocument.create().append("firstname", "janduin"), //
						"2", RedisDocument.create().append("firstname", "tam")));

		Person target = read(Person.class, document);

		assertThat(target.favoredRelatives).isNotNull();
		assertThat(target.favoredRelatives.get(1)).isNotNull();
		assertThat(target.favoredRelatives.get(1).firstname).isEqualTo("janduin");
		assertThat(target.favoredRelatives.get(2)).isNotNull();
		assertThat(target.favoredRelatives.get(2).firstname).isEqualTo("tam");
	}

	@Test // DATAREDIS-425
	void writeAppendsTypeInformationCorrectlyForMapWithComplexObjects() {

		Map<String, Person> map = new LinkedHashMap<>();
		Person lews = new TaVeren();
		lews.firstname = "lews";
		map.put("previous-incarnation", lews);

		rand.relatives = map;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containingTypeHint("relatives.[previous-incarnation]._class", TaVeren.class);
	}

	@Test // DATAREDIS-425
	void readConsidersTypeInformationCorrectlyForMapWithComplexObjects() {

		RedisDocument document = RedisDocument.create().append("relatives",
				Map.of("previous-incarnation", RedisDocument.create() //
						.append("_class", TaVeren.class.getName()) //
						.append("firstname", "lews")));

		Person target = read(Person.class, document);

		assertThat(target.relatives.get("previous-incarnation")).isNotNull();
		assertThat(target.relatives.get("previous-incarnation")).isInstanceOf(TaVeren.class);
		assertThat(target.relatives.get("previous-incarnation").firstname).isEqualTo("lews");
	}

	@Test // DATAREDIS-425
	void writesIntegerValuesCorrectly() {

		rand.age = 20;

		assertThat(write(rand)).containsEntry("age", "20");
	}

	@Test // DATAREDIS-425
	void writesLocalDateTimeValuesCorrectly() {

		rand.localDateTime = LocalDateTime.parse("2016-02-19T10:18:01");

		assertThat(write(rand)).containsEntry("localDateTime", "2016-02-19T10:18:01");
	}

	@Test // DATAREDIS-425
	void readsLocalDateTimeValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("localDateTime", "2016-02-19T10:18:01"));

		assertThat(target.localDateTime).isEqualTo(LocalDateTime.parse("2016-02-19T10:18:01"));
	}

	@Test // DATAREDIS-425
	void writesLocalDateValuesCorrectly() {

		rand.localDate = LocalDate.parse("2016-02-19");

		assertThat(write(rand)).containsEntry("localDate", "2016-02-19");
	}

	@Test // DATAREDIS-425
	void readsLocalDateValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("localDate", "2016-02-19"));

		assertThat(target.localDate).isEqualTo(LocalDate.parse("2016-02-19"));
	}

	@Test // DATAREDIS-425
	void writesLocalTimeValuesCorrectly() {

		rand.localTime = LocalTime.parse("11:12:13");

		assertThat(write(rand)).containsEntry("localTime", "11:12:13");
	}

	@Test // DATAREDIS-425
	void readsLocalTimeValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("localTime", "11:12"));

		assertThat(target.localTime).isEqualTo(LocalTime.parse("11:12:00"));
	}

	@Test // DATAREDIS-425
	void writesZonedDateTimeValuesCorrectly() {

		rand.zonedDateTime = ZonedDateTime.parse("2007-12-03T10:15:30+01:00[Europe/Paris]");

		assertThat(write(rand)).containsEntry("zonedDateTime", "2007-12-03T10:15:30+01:00[Europe/Paris]");
	}

	@Test // DATAREDIS-425
	void readsZonedDateTimeValuesCorrectly() {

		Person target = read(Person.class,
				RedisDocument.create().append("zonedDateTime", "2007-12-03T10:15:30+01:00[Europe/Paris]"));

		assertThat(target.zonedDateTime).isEqualTo(ZonedDateTime.parse("2007-12-03T10:15:30+01:00[Europe/Paris]"));
	}

	@Test // DATAREDIS-425
	void writesInstantValuesCorrectly() {

		rand.instant = Instant.parse("2007-12-03T10:15:30.01Z");

		assertThat(write(rand)).containsEntry("instant", "2007-12-03T10:15:30.010Z");
	}

	@Test // DATAREDIS-425
	void readsInstantValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("instant", "2007-12-03T10:15:30.01Z"));

		assertThat(target.instant).isEqualTo(Instant.parse("2007-12-03T10:15:30.01Z"));
	}

	@Test // DATAREDIS-425
	void writesZoneIdValuesCorrectly() {

		rand.zoneId = ZoneId.of("Europe/Paris");

		assertThat(write(rand)).containsEntry("zoneId", "Europe/Paris");
	}

	@Test // DATAREDIS-425, GH-2307
	void readsZoneIdValuesCorrectly() {

		RedisDocument document = RedisDocument.create().append("zoneId",
				new AliasedValue(typeHint("java.time.ZoneRegion"), "Europe/Paris"));

		Person target = read(Person.class, document);

		assertThat(target.zoneId).isEqualTo(ZoneId.of("Europe/Paris"));
	}

	@Test // DATAREDIS-425
	void writesDurationValuesCorrectly() {

		rand.duration = Duration.parse("P2DT3H4M");

		assertThat(write(rand)).containsEntry("duration", "PT51H4M");
	}

	@Test // DATAREDIS-425
	void readsDurationValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("duration", "PT51H4M"));

		assertThat(target.duration).isEqualTo(Duration.parse("P2DT3H4M"));
	}

	@Test // DATAREDIS-425
	void writesPeriodValuesCorrectly() {

		rand.period = Period.parse("P1Y2M25D");

		assertThat(write(rand)).containsEntry("period", "P1Y2M25D");
	}

	@Test // DATAREDIS-425
	void readsPeriodValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("period", "P1Y2M25D"));

		assertThat(target.period).isEqualTo(Period.parse("P1Y2M25D"));
	}

	@Test // DATAREDIS-425, DATAREDIS-593
	void writesEnumValuesCorrectly() {

		rand.gender = Gender.FEMALE;

		assertThat(write(rand)).containsEntry("gender", "FEMALE");
	}

	@Test // DATAREDIS-425, DATAREDIS-593
	void readsEnumValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("gender", "FEMALE"));

		assertThat(target.gender).isEqualTo(Gender.FEMALE);
	}

	@Test // DATAREDIS-425
	void writesBooleanValuesCorrectly() {

		rand.alive = Boolean.TRUE;

		assertThat(write(rand)).containsEntry("alive", "true");
	}

	@Test // DATAREDIS-425
	void readsBooleanValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("alive", "1"));

		assertThat(target.alive).isEqualTo(Boolean.TRUE);
	}

	@Test // DATAREDIS-425
	void readsStringBooleanValuesCorrectly() {

		Person target = read(Person.class, RedisDocument.create().append("alive", "true"));

		assertThat(target.alive).isEqualTo(Boolean.TRUE);
	}

	@Test // DATAREDIS-425
	void writesDateValuesCorrectly() {

		Calendar cal = Calendar.getInstance();
		cal.set(1978, Calendar.NOVEMBER, 25);

		rand.birthdate = cal.getTime();

		assertThat(write(rand)).containsEntry("birthdate", rand.birthdate);
	}

	@Test // DATAREDIS-425
	void readsDateValuesCorrectly() {

		Calendar cal = Calendar.getInstance();
		cal.set(1978, Calendar.NOVEMBER, 25);

		Date date = cal.getTime();

		Person target = read(Person.class,
				RedisDocument.create().append("birthdate", Long.valueOf(date.getTime()).toString()));

		assertThat(target.birthdate).isEqualTo(date);
	}

	@Test // DATAREDIS-425
	void writeSingleReferenceOnRootCorrectly() {

		Location location = new Location();
		location.id = "1";
		location.name = "tar valon";

		rand.location = location;

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("location", "locations:1") //
				.without("location.id") //
				.without("location.name");
	}

	@Test // DATAREDIS-425
	void readLoadsReferenceDataOnRootCorrectly() {

		Location location = new Location();
		location.id = "1";
		location.name = "tar valon";

		Map<String, String> locationMap = new LinkedHashMap<>();
		locationMap.put("id", location.id);
		locationMap.put("name", location.name);

		when(resolverMock.resolveReference(eq("1"), eq("locations")))
				.thenReturn(Bucket.newBucketFromStringMap(locationMap).rawMap());

		Person target = read(Person.class, RedisDocument.create().append("location", "locations:1"));

		assertThat(target.location).isEqualTo(location);
	}

	@Test // DATAREDIS-425
	void writeSingleReferenceOnNestedElementCorrectly() {

		Location location = new Location();
		location.id = "1";
		location.name = "tar valon";

		Person egwene = new Person();
		egwene.location = location;

		rand.coworkers = Collections.singletonList(egwene);

		assertThat(write(rand)).containsEntry("coworkers.[0].location", "locations:1") //
				.without("coworkers.[0].location.id") //
				.without("coworkers.[0].location.name");
	}

	@Test // DATAREDIS-425
	void readLoadsReferenceDataOnNestedElementCorrectly() {

		Location location = new Location();
		location.id = "1";
		location.name = "tar valon";

		Map<String, String> locationMap = new LinkedHashMap<>();
		locationMap.put("id", location.id);
		locationMap.put("name", location.name);

		when(resolverMock.resolveReference(eq("1"), eq("locations")))
				.thenReturn(Bucket.newBucketFromStringMap(locationMap).rawMap());

		RedisDocument document = RedisDocument.create().append("coworkers",
				List.of(RedisDocument.create().append("location", "locations:1")));

		Person target = read(Person.class, document);

		assertThat(target.coworkers.get(0).location).isEqualTo(location);
	}

	@Test // DATAREDIS-425
	void writeListOfReferencesOnRootCorrectly() {

		Location tarValon = new Location();
		tarValon.id = "1";
		tarValon.name = "tar valon";

		Location falme = new Location();
		falme.id = "2";
		falme.name = "falme";

		Location tear = new Location();
		tear.id = "3";
		tear.name = "city of tear";

		rand.visited = Arrays.asList(tarValon, falme, tear);

		RedisDocumentTestData target = write(rand);

		assertThat(target).containsEntry("visited.[0]", "locations:1") //
				.containsEntry("visited.[1]", "locations:2") //
				.containsEntry("visited.[2]", "locations:3");
	}

	@Test // DATAREDIS-425
	void readLoadsListOfReferencesOnRootCorrectly() {

		Location tarValon = new Location();
		tarValon.id = "1";
		tarValon.name = "tar valon";

		Location falme = new Location();
		falme.id = "2";
		falme.name = "falme";

		Location tear = new Location();
		tear.id = "3";
		tear.name = "city of tear";

		Map<String, String> tarValonMap = new LinkedHashMap<>();
		tarValonMap.put("id", tarValon.id);
		tarValonMap.put("name", tarValon.name);

		Map<String, String> falmeMap = new LinkedHashMap<>();
		falmeMap.put("id", falme.id);
		falmeMap.put("name", falme.name);

		Map<String, String> tearMap = new LinkedHashMap<>();
		tearMap.put("id", tear.id);
		tearMap.put("name", tear.name);

		when(resolverMock.resolveReference(eq("1"), eq("locations")))
				.thenReturn(Bucket.newBucketFromStringMap(tarValonMap).rawMap());
		when(resolverMock.resolveReference(eq("2"), eq("locations")))
				.thenReturn(Bucket.newBucketFromStringMap(falmeMap).rawMap());
		when(resolverMock.resolveReference(eq("3"), eq("locations")))
				.thenReturn(Bucket.newBucketFromStringMap(tearMap).rawMap());

		RedisDocument document = RedisDocument.create().append("visited",
				List.of("locations:1", "locations:2", "locations:3"));

		Person target = read(Person.class, document);

		assertThat(target.visited.get(0)).isEqualTo(tarValon);
		assertThat(target.visited.get(1)).isEqualTo(falme);
		assertThat(target.visited.get(2)).isEqualTo(tear);
	}

	@Test // DATAREDIS-425, DATAREDIS-634
	void writeShouldHonorCustomConversionOnRootType() {

		RedisCustomConversions customConversions = new RedisCustomConversions(
				Collections.singletonList(new AddressToBytesConverter()));

		RedisMappingContext mappingContext = new RedisMappingContext();
		mappingContext.setSimpleTypeHolder(customConversions.getSimpleTypeHolder());

		this.converter = new MappingRedisConverter(mappingContext, null, resolverMock);
		this.converter.setCustomConversions(customConversions);
		this.converter.afterPropertiesSet();

		Address address = new Address();
		address.country = "Tel'aran'rhiod";
		address.city = "unknown";

		assertThat(write(address).get("_raw")).contains("\"city\":\"unknown\"").contains("\"country\":\"Tel'aran'rhiod\"");
	}

	@Test // DATAREDIS-425, DATAREDIS-634
	void writeShouldHonorCustomConversionOnNestedType() {

		RedisCustomConversions customConversions = new RedisCustomConversions(
				Collections.singletonList(new AddressToBytesConverter()));

		RedisMappingContext mappingContext = new RedisMappingContext();
		mappingContext.setSimpleTypeHolder(customConversions.getSimpleTypeHolder());

		this.converter = new MappingRedisConverter(mappingContext, null, resolverMock);
		this.converter.setCustomConversions(customConversions);
		this.converter.afterPropertiesSet();

		Address address = new Address();
		address.country = "Tel'aran'rhiod";
		address.city = "unknown";
		rand.address = address;

		assertThat(write(rand).get("address")).contains("\"city\":\"unknown\"").contains("\"country\":\"Tel'aran'rhiod\"");
	}

	@Test // DATAREDIS-425
	void readShouldHonorCustomConversionOnRootType() {

		this.converter = new MappingRedisConverter(null, null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new BytesToAddressConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("_raw",
				"{\"city\":\"unknown\",\"country\":\"Tel'aran'rhiod\"}");

		Address target = read(Address.class, document);

		assertThat(target.city).isEqualTo("unknown");
		assertThat(target.country).isEqualTo("Tel'aran'rhiod");
	}

	@Test // DATAREDIS-425
	void readShouldHonorCustomConversionOnNestedType() {

		this.converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new BytesToAddressConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("address",
				"{\"city\":\"unknown\",\"country\":\"Tel'aran'rhiod\"}");

		Person target = read(Person.class, document);

		assertThat(target.address).isNotNull();
		assertThat(target.address.city).isEqualTo("unknown");
		assertThat(target.address.country).isEqualTo("Tel'aran'rhiod");
	}

	@Test // DATAREDIS-544
	void readShouldHonorCustomConversionOnNestedTypeViaConstructorCreation() {

		this.converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new BytesToAddressConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("address",
				"{\"city\":\"unknown\",\"country\":\"Tel'aran'rhiod\"}");

		PersonWithConstructorAndAddress target = read(PersonWithConstructorAndAddress.class, document);

		assertThat(target.address).isNotNull();
		assertThat(target.address.city).isEqualTo("unknown");
		assertThat(target.address.country).isEqualTo("Tel'aran'rhiod");
	}

	@Test // DATAREDIS-425
	void writeShouldConsiderMapConvertersForRootType() {

		this.converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new SpeciesToMapConverter())));
		this.converter.afterPropertiesSet();

		Species myrddraal = new Species();
		myrddraal.name = "myrddraal";
		myrddraal.alsoKnownAs = Arrays.asList("halfmen", "fades", "neverborn");

		assertThat(write(myrddraal)).containsEntry("species-name", "myrddraal").containsEntry("species-nicknames",
				"halfmen,fades,neverborn");
	}

	@Test // DATAREDIS-425
	void writeShouldConsiderMapConvertersForNestedType() {

		this.converter = new MappingRedisConverter(null, null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new SpeciesToMapConverter())));
		this.converter.afterPropertiesSet();

		rand.species = new Species();
		rand.species.name = "human";

		assertThat(write(rand)).containsEntry("species.species-name", "human");
	}

	@Test // DATAREDIS-425
	void readShouldConsiderMapConvertersForRootType() {

		this.converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new MapToSpeciesConverter())));
		this.converter.afterPropertiesSet();

		Species target = read(Species.class, RedisDocument.create().append("species-name", "trolloc"));

		assertThat(target).isNotNull();
		assertThat(target.name).isEqualTo("trolloc");
	}

	@Test // DATAREDIS-425
	void readShouldConsiderMapConvertersForNestedType() {

		this.converter = new MappingRedisConverter(null, null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new MapToSpeciesConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("species",
				RedisDocument.create().append("species-name", "trolloc"));

		Person target = read(Person.class, document);

		assertThat(target).isNotNull();
		assertThat(target.species.name).isEqualTo("trolloc");
	}

	@Test // DATAREDIS-425
	void writeShouldConsiderMapConvertersInsideLists() {

		this.converter = new MappingRedisConverter(new RedisMappingContext(), null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new SpeciesToMapConverter())));
		this.converter.afterPropertiesSet();

		TheWheelOfTime twot = new TheWheelOfTime();
		twot.species = new ArrayList<>();

		Species myrddraal = new Species();
		myrddraal.name = "myrddraal";
		myrddraal.alsoKnownAs = Arrays.asList("halfmen", "fades", "neverborn");
		twot.species.add(myrddraal);

		assertThat(write(twot)).containsEntry("species.[0].species-name", "myrddraal")
				.containsEntry("species.[0].species-nicknames", "halfmen,fades,neverborn");
	}

	@Test // DATAREDIS-425
	void readShouldConsiderMapConvertersForValuesInList() {

		this.converter = new MappingRedisConverter(null, null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new MapToSpeciesConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("species",
				List.of(RedisDocument.create().append("species-name", "trolloc")));

		TheWheelOfTime target = read(TheWheelOfTime.class, document);

		assertThat(target).isNotNull();
		assertThat(target.species).isNotNull();
		assertThat(target.species.get(0)).isNotNull();
		assertThat(target.species.get(0).name).isEqualTo("trolloc");
	}

	@Test // DATAREDIS-492
	void writeHandlesArraysOfSimpleTypeProperly() {

		WithArrays source = new WithArrays();
		source.arrayOfSimpleTypes = new String[] { "rand", "mat", "perrin" };

		assertThat(write(source)).containsEntry("arrayOfSimpleTypes.[0]", "rand")
				.containsEntry("arrayOfSimpleTypes.[1]", "mat").containsEntry("arrayOfSimpleTypes.[2]", "perrin");
	}

	@Test // DATAREDIS-492
	void readHandlesArraysOfSimpleTypeProperly() {

		RedisDocument document = RedisDocument.create().append("arrayOfSimpleTypes", List.of("rand", "mat", "perrin"));

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.arrayOfSimpleTypes).isEqualTo(new String[] { "rand", "mat", "perrin" });
	}

	@Test // GH-1981
	void readHandlesByteArrays() {

		RedisDocument document = RedisDocument.create() //
				.append("avatar", "foo-bar-baz".getBytes()) //
				.append("otherAvatar", "foo-bar-baz".getBytes());

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.avatar).isEqualTo("foo-bar-baz".getBytes());
	}

	@Test // GH-1981
	void writeHandlesByteArrays() {

		WithArrays withArrays = new WithArrays();
		withArrays.avatar = "foo-bar-baz".getBytes();

		assertThat(write(withArrays)).containsEntry("avatar", "foo-bar-baz");
	}

	@Test // GH-1981
	void readHandlesByteArraysUsingCollectionRepresentation() {

		RedisDocument document = RedisDocument.create().append("avatar", List.of("102", "111", "111"));

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.avatar).isEqualTo("foo".getBytes());
	}

	@Test // DATAREDIS-492
	void writeHandlesArraysOfComplexTypeProperly() {

		WithArrays source = new WithArrays();

		Species trolloc = new Species();
		trolloc.name = "trolloc";

		Species myrddraal = new Species();
		myrddraal.name = "myrddraal";
		myrddraal.alsoKnownAs = Arrays.asList("halfmen", "fades", "neverborn");

		source.arrayOfCompexTypes = new Species[] { trolloc, myrddraal };

		assertThat(write(source)).containsEntry("arrayOfCompexTypes.[0].name", "trolloc") //
				.containsEntry("arrayOfCompexTypes.[1].name", "myrddraal") //
				.containsEntry("arrayOfCompexTypes.[1].alsoKnownAs.[0]", "halfmen") //
				.containsEntry("arrayOfCompexTypes.[1].alsoKnownAs.[1]", "fades") //
				.containsEntry("arrayOfCompexTypes.[1].alsoKnownAs.[2]", "neverborn");
	}

	@Test // DATAREDIS-492
	void readHandlesArraysOfComplexTypeProperly() {

		RedisDocument document = RedisDocument.create().append("arrayOfCompexTypes", List.of( //
				RedisDocument.create().append("name", "trolloc"), //
				RedisDocument.create().append("name", "myrddraal") //
						.append("alsoKnownAs", List.of("halfmen", "fades", "neverborn"))));

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.arrayOfCompexTypes[0]).isNotNull();
		assertThat(target.arrayOfCompexTypes[0].name).isEqualTo("trolloc");
		assertThat(target.arrayOfCompexTypes[1]).isNotNull();
		assertThat(target.arrayOfCompexTypes[1].name).isEqualTo("myrddraal");
		assertThat(target.arrayOfCompexTypes[1].alsoKnownAs).containsExactly("halfmen", "fades", "neverborn");
	}

	@Test // DATAREDIS-489
	void writeHandlesArraysOfObjectTypeProperly() {

		Species trolloc = new Species();
		trolloc.name = "trolloc";

		WithArrays source = new WithArrays();
		source.arrayOfObject = new Object[] { "rand", trolloc, 100L };

		assertThat(write(source)).containsEntry("arrayOfObject.[0]", "rand") //
				.containsEntry("arrayOfObject.[0]._class", "java.lang.String")
				.containsEntry("arrayOfObject.[1]._class", Species.class.getName()) //
				.containsEntry("arrayOfObject.[1].name", "trolloc") //
				.containsEntry("arrayOfObject.[2]._class", "java.lang.Long") //
				.containsEntry("arrayOfObject.[2]", "100");
	}

	@Test // DATAREDIS-489
	void readHandlesArraysOfObjectTypeProperly() {

		RedisDocument document = RedisDocument.create().append("arrayOfObject", List.of( //
				new AliasedValue(typeHint("java.lang.String"), "rand"), //
				RedisDocument.create().append("_class", Species.class.getName()).append("name", "trolloc"), //
				new AliasedValue(typeHint("java.lang.Long"), "100")));

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.arrayOfObject[0]).isNotNull();
		assertThat(target.arrayOfObject[0]).isInstanceOf(String.class);
		assertThat(target.arrayOfObject[1]).isNotNull();
		assertThat(target.arrayOfObject[1]).isInstanceOf(Species.class);
		assertThat(target.arrayOfObject[2]).isNotNull();
		assertThat(target.arrayOfObject[2]).isInstanceOf(Long.class);
	}

	@Test // DATAREDIS-489
	void writeShouldAppendTyeHintToObjectPropertyValueTypesCorrectly() {

		TypeWithObjectValueTypes sample = new TypeWithObjectValueTypes();
		sample.object = "bar";

		RedisDocumentTestData bucket = write(sample);

		assertThat(bucket).containsEntry("object", "bar").containsEntry("object._class", "java.lang.String");
	}

	@Test // DATAREDIS-489
	void shouldWriteReadObjectPropertyValueTypeCorrectly() {

		TypeWithObjectValueTypes di = new TypeWithObjectValueTypes();
		di.object = "foo";

		RedisDocumentTestData rd = write(di);

		TypeWithObjectValueTypes result = read(TypeWithObjectValueTypes.class, rd.getDocument());
		assertThat(result.object).isInstanceOf(String.class);
	}

	@Test // DATAREDIS-489
	void writeShouldAppendTyeHintToObjectMapValueTypesCorrectly() {

		TypeWithObjectValueTypes sample = new TypeWithObjectValueTypes();
		sample.map.put("string", "bar");
		sample.map.put("long", 1L);
		sample.map.put("date", new Date());

		RedisDocumentTestData bucket = write(sample);

		assertThat(bucket).containsEntry("map.[string]", "bar").containsEntry("map.[string]._class", "java.lang.String");
		assertThat(bucket).containsEntry("map.[long]", "1").containsEntry("map.[long]._class", "java.lang.Long");
		assertThat(bucket).containsEntry("map.[date]._class", "java.util.Date");
	}

	@Test // DATAREDIS-489
	void shouldWriteReadObjectMapValueTypeCorrectly() {

		TypeWithObjectValueTypes sample = new TypeWithObjectValueTypes();
		sample.map.put("string", "bar");
		sample.map.put("long", 1L);
		sample.map.put("date", new Date());

		RedisDocumentTestData rd = write(sample);

		TypeWithObjectValueTypes result = read(TypeWithObjectValueTypes.class, rd.getDocument());
		assertThat(result.map.get("string")).isInstanceOf(String.class);
		assertThat(result.map.get("long")).isInstanceOf(Long.class);
		assertThat(result.map.get("date")).isInstanceOf(Date.class);
	}

	@Test // DATAREDIS-489
	void writeShouldAppendTyeHintToObjectListValueTypesCorrectly() {

		TypeWithObjectValueTypes sample = new TypeWithObjectValueTypes();
		sample.list.add("string");
		sample.list.add(1L);
		sample.list.add(new Date());

		RedisDocumentTestData bucket = write(sample);

		assertThat(bucket).containsEntry("list.[0]", "string").containsEntry("list.[0]._class", "java.lang.String");
		assertThat(bucket).containsEntry("list.[1]", "1").containsEntry("list.[1]._class", "java.lang.Long");
		assertThat(bucket).containsEntry("list.[2]._class", "java.util.Date");
	}

	@Test // DATAREDIS-489
	void shouldWriteReadObjectListValueTypeCorrectly() {

		TypeWithObjectValueTypes sample = new TypeWithObjectValueTypes();
		sample.list.add("string");
		sample.list.add(1L);
		sample.list.add(new Date());

		RedisDocumentTestData rd = write(sample);

		TypeWithObjectValueTypes result = read(TypeWithObjectValueTypes.class, rd.getDocument());
		assertThat(result.list.get(0)).isInstanceOf(String.class);
		assertThat(result.list.get(1)).isInstanceOf(Long.class);
		assertThat(result.list.get(2)).isInstanceOf(Date.class);
	}

	@Test // DATAREDIS-909
	void shouldWriteReadObjectWithConstructorConversion() {

		Device sample = new Device(Instant.now(), Collections.singleton("foo"));

		RedisDocumentTestData rd = write(sample);

		Device result = read(Device.class, rd.getDocument());
		assertThat(result.now).isEqualTo(sample.now);
		assertThat(result.profiles).isEqualTo(sample.profiles);
	}

	@Test // DATAREDIS-509
	void writeHandlesArraysOfPrimitivesProperly() {

		RedisDocument document = RedisDocument.create().append("arrayOfPrimitives", List.of("1", "2", "3"));

		WithArrays target = read(WithArrays.class, document);

		assertThat(target.arrayOfPrimitives[0]).isEqualTo(1);
		assertThat(target.arrayOfPrimitives[1]).isEqualTo(2);
		assertThat(target.arrayOfPrimitives[2]).isEqualTo(3);
	}

	@Test // DATAREDIS-509
	void readHandlesArraysOfPrimitivesProperly() {

		WithArrays source = new WithArrays();
		source.arrayOfPrimitives = new int[] { 1, 2, 3 };
		assertThat(write(source)).containsEntry("arrayOfPrimitives.[0]", "1").containsEntry("arrayOfPrimitives.[1]", "2")
				.containsEntry("arrayOfPrimitives.[2]", "3");
	}

	@Test // DATAREDIS-875
	void shouldNotWriteTypeHintForPrimitveTypes() {

		Size source = new Size();
		source.height = 1;

		assertThat(write(source)).without("height._class");
	}

	@Test // DATAREDIS-875
	void shouldReadPrimitveTypes() {
		assertThat(read(Size.class, RedisDocument.create().append("height", "1000")).height).isEqualTo(1000);
	}

	@Test // DATAREDIS-925
	void readUUID() {

		UUID uuid = UUID.randomUUID();

		assertThat(read(JustSomeDifferentPropertyTypes.class, RedisDocument.create().append("uuid", uuid.toString())).uuid)
				.isEqualTo(uuid);
	}

	@Test // DATAREDIS-925
	void writeUUID() {

		JustSomeDifferentPropertyTypes source = new JustSomeDifferentPropertyTypes();
		source.uuid = UUID.randomUUID();

		assertThat(write(source)).containsEntry("uuid", source.uuid.toString());
	}

	@Test // DATAREDIS-955
	void readInnerListShouldNotInfluenceOuterWithSameName() {

		RedisDocument document = RedisDocument.create() //
				.append("inners", List.of(RedisDocument.create().append("values", List.of("i-1", "i-2")))) //
				.append("values", List.of("o-1", "o-2"));

		Outer outer = read(Outer.class, document);

		assertThat(outer.values).isEqualTo(Arrays.asList("o-1", "o-2"));
		assertThat(outer.inners.get(0).values).isEqualTo(Arrays.asList("i-1", "i-2"));
	}

	@Test // DATAREDIS-955
	void readInnerListShouldNotInfluenceOuterWithSameNameWhenNull() {

		RedisDocument document = RedisDocument.create() //
				.append("inners", List.of(RedisDocument.create().append("values", List.of("i-1", "i-2"))));

		Outer outer = read(Outer.class, document);

		assertThat(outer.values).isNull();
		assertThat(outer.inners.get(0).values).isEqualTo(Arrays.asList("i-1", "i-2"));
	}

	@Test // DATAREDIS-911
	void readEntityWithCustomConverter() {

		this.converter = new MappingRedisConverter(null, null, resolverMock);
		this.converter
				.setCustomConversions(new RedisCustomConversions(Collections.singletonList(new BytesToAccountInfoConverter())));
		this.converter.afterPropertiesSet();

		RedisDocument document = RedisDocument.create().append("_raw",
				"ai-id-1|123456|Golam Mazid Sajib".getBytes(StandardCharsets.UTF_8));

		AccountInfo target = read(AccountInfo.class, document);

		assertThat(target.getAccount()).isEqualTo("123456");
		assertThat(target.getAccountName()).isEqualTo("Golam Mazid Sajib");
	}

	@Test // GH-2349
	void writeGenericEntity() {

		WithGenericEntity<User> generic = new WithGenericEntity<>();
		generic.entity = new User("hello");

		RedisDocumentTestData target = write(generic);

		assertThat(target.getDocument()).hasSize(2);
		assertThat(target).containsEntry("_class", WithGenericEntity.class.getName()) //
				.containsEntry("entity.name", "hello") //
				.containsEntry("entity._class", User.class.getName());
	}

	@Test // GH-2349
	void readGenericEntity() {

		RedisDocument document = RedisDocument.create().append("entity", RedisDocument.create() //
				.append("name", "hello") //
				.append("_class", User.class.getName()));

		WithGenericEntity<User> generic = read(WithGenericEntity.class, document);

		assertThat(generic.entity).isNotNull();
		assertThat(generic.entity.name).isEqualTo("hello");
	}

	@Test // GH-2168, GH-3179
	void writePlainList() {

		List<Object> source = Arrays.asList("Hello", "stream", "message", 100L);
		RedisDocumentTestData target = write(source);

		assertThat(target) //
				.containsEntry("_class", "java.util.List") //
				.containsEntry("[0]", "Hello") //
				.containsEntry("[0]._class", "java.lang.String") //
				.containsEntry("[1]", "stream") //
				.containsEntry("[2]", "message") //
				.containsEntry("[3]", "100") //
				.containsEntry("[3]._class", "java.lang.Long");
	}

	@Test // DATAREDIS-1175
	void readPlainList() {

		RedisDocument document = RedisDocument.create() //
				.append("[0]", new AliasedValue(typeHint("java.lang.String"), "Hello")) //
				.append("[1]", new AliasedValue(typeHint("java.lang.String"), "stream")) //
				.append("[2]", new AliasedValue(typeHint("java.lang.String"), "message")) //
				.append("[3]", new AliasedValue(typeHint("java.lang.Long"), "100"));

		List target = read(List.class, document);

		assertThat(target).containsExactly("Hello", "stream", "message", 100L);
	}

	@ParameterizedTest // GH-3179
	@MethodSource("justCollections")
	void readsPlainCollectionIfObjectTypeRequested(Class<?> type, Collection<Object> collection) {

		RedisDocumentTestData source = write(collection);

		Object target = read(Object.class, source.getDocument());

		assertThat(target).isInstanceOf(type).asInstanceOf(InstanceOfAssertFactories.COLLECTION)
				.containsExactlyElementsOf(collection);
	}

	private static Stream<Arguments> justCollections() {
		return Stream.of(Arguments.of(List.class, Arrays.asList("Hello", "stream", "message", 100L)),
				Arguments.of(Set.class, Set.of("Hello", "stream", "message", 100L)),
				Arguments.of(EnumSet.class, EnumSet.allOf(Gender.class)));
	}

	private RedisDocumentTestData write(Object source) {

		RedisDocument document = RedisDocument.create();
		converter.writeDocument(source, document);
		return RedisDocumentTestData.from(document);
	}

	private <T> T read(Class<T> type, RedisDocument source) {
		return converter.readDocument(type, source);
	}

	@WritingConverter
	static class AddressToBytesConverter implements Converter<Address, byte[]> {

		private final ObjectMapper mapper;
		private final Jackson2JsonRedisSerializer<Address> serializer;

		AddressToBytesConverter() {

			mapper = new ObjectMapper();
			mapper.setVisibility(mapper.getSerializationConfig().getDefaultVisibilityChecker()
					.withFieldVisibility(Visibility.ANY).withGetterVisibility(Visibility.NONE)
					.withSetterVisibility(Visibility.NONE).withCreatorVisibility(Visibility.NONE));

			serializer = new Jackson2JsonRedisSerializer<>(Address.class);
			serializer.setObjectMapper(mapper);
		}

		@Override
		public byte[] convert(Address value) {
			return serializer.serialize(value);
		}
	}

	@WritingConverter
	static class SpeciesToMapConverter implements Converter<Species, Map<String, byte[]>> {

		@Override
		public Map<String, byte[]> convert(Species source) {

			if (source == null) {
				return null;
			}

			Map<String, byte[]> map = new LinkedHashMap<>();
			if (source.name != null) {
				map.put("species-name", source.name.getBytes(Charset.forName("UTF-8")));
			}
			map.put("species-nicknames",
					StringUtils.collectionToCommaDelimitedString(source.alsoKnownAs).getBytes(Charset.forName("UTF-8")));
			return map;
		}
	}

	@ReadingConverter
	static class MapToSpeciesConverter implements Converter<Map<String, byte[]>, Species> {

		@Override
		public Species convert(Map<String, byte[]> source) {

			if (source == null || source.isEmpty()) {
				return null;
			}

			Species species = new Species();

			if (source.containsKey("species-name")) {
				species.name = new String(source.get("species-name"), Charset.forName("UTF-8"));
			}
			if (source.containsKey("species-nicknames")) {
				species.alsoKnownAs = Arrays.asList(StringUtils
						.commaDelimitedListToStringArray(new String(source.get("species-nicknames"), Charset.forName("UTF-8"))));
			}
			return species;
		}
	}

	@ReadingConverter
	static class BytesToAddressConverter implements Converter<byte[], Address> {

		private final ObjectMapper mapper;
		private final Jackson2JsonRedisSerializer<Address> serializer;

		BytesToAddressConverter() {

			mapper = new ObjectMapper();
			mapper.setVisibility(mapper.getSerializationConfig().getDefaultVisibilityChecker()
					.withFieldVisibility(Visibility.ANY).withGetterVisibility(Visibility.NONE)
					.withSetterVisibility(Visibility.NONE).withCreatorVisibility(Visibility.NONE));

			serializer = new Jackson2JsonRedisSerializer<>(Address.class);
			serializer.setObjectMapper(mapper);
		}

		@Override
		public Address convert(byte[] value) {
			return serializer.deserialize(value);
		}
	}

	@WritingConverter
	static class AccountInfoToBytesConverter implements Converter<AccountInfo, byte[]> {

		@Override
		public byte[] convert(AccountInfo accountInfo) {
			StringBuilder resp = new StringBuilder();
			resp.append(accountInfo.getId()).append("|").append(accountInfo.getAccount()).append("|")
					.append(accountInfo.getAccountName());
			return resp.toString().getBytes(StandardCharsets.UTF_8);
		}
	}

	@ReadingConverter
	static class BytesToAccountInfoConverter implements Converter<byte[], AccountInfo> {

		@Override
		public AccountInfo convert(byte[] bytes) {
			String[] values = new String(bytes, StandardCharsets.UTF_8).split("\\|");
			AccountInfo accountInfo = new AccountInfo();
			accountInfo.setId(values[0]);
			accountInfo.setAccount(values[1]);
			accountInfo.setAccountName(values[2]);
			return accountInfo;
		}
	}

	static class WithGenericEntity<T> {

		T entity;
	}

	static class User {

		private String name;

		public User(String name) {
			this.name = name;
		}

		@Override
		public String toString() {
			return this.name;
		}
	}

	private static RedisDocument typeHint(String alias) {
		return RedisDocument.create().append(DefaultRedisDocumentTypeMapper.DEFAULT_TYPE_KEY, alias);
	}

}
