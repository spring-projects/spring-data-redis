/*
 * Copyright 2011-present the original author or authors.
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
import static org.assertj.core.api.Assumptions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.data.redis.ObjectFactory;
import org.springframework.data.redis.RawObjectFactory;
import org.springframework.data.redis.connection.RedisListCommands;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.test.condition.EnabledOnCommand;

/**
 * Integration tests for RedisList
 *
 * @author Costin Leau
 * @author Jennifer Hickey
 * @author Mark Paluch
 * @author John Blum
 * @author Jialin Chen
 * @author JungKyun Ryu
 * @author Minsu Kim
 */
public abstract class AbstractRedisListIntegrationTests<T> extends AbstractRedisCollectionIntegrationTests<T> {

	protected RedisList<T> list;

	/**
	 * Constructs a new {@link AbstractRedisListIntegrationTests}.
	 *
	 * @param factory {@link ObjectFactory} used to create different types of elements to store in the list.
	 * @param template {@link RedisTemplate} used to perform operations on Redis.
	 */
	@SuppressWarnings("rawtypes")
	AbstractRedisListIntegrationTests(ObjectFactory<T> factory, RedisTemplate template) {
		super(factory, template);
	}

	@SuppressWarnings("unchecked")
	@BeforeEach
	public void setUp() throws Exception {

		super.setUp();
		this.list = (RedisList<T>) this.collection;
	}

	@Test // GH-3471
	void getFromEmptyListShouldThrowIndexOutOfBoundsException() {
		assertThatIndexOutOfBoundsException().isThrownBy(() -> list.get(0));
	}

	@Test // GH-3471
	void getAtSizeShouldThrowIndexOutOfBoundsException() {

		list.add(getT());
		list.add(getT());

		assertThatIndexOutOfBoundsException().isThrownBy(() -> list.get(2));
	}

	@Test
	void testAddIndexObjectHead() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(list, t1, t2);

		assertThat(list.get(0)).isEqualTo(t1);
		list.add(0, t3);
		assertThat(list.get(0)).isEqualTo(t3);
	}

	@Test
	void testAddIndexObjectTail() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(list, t1, t2);

		assertThat(list.get(1)).isEqualTo(t2);
		list.add(2, t3);
		assertThat(list.get(2)).isEqualTo(t3);
	}

	@Test
	void testAddIndexObjectMiddle() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(list, t1, t2);

		assertThat(list.get(0)).isEqualTo(t1);
		assertThatIllegalArgumentException().isThrownBy(() -> list.add(1, t3));
	}

	@Test
	void addAllIndexCollectionHead() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();

		Collections.addAll(list, t1, t2);

		List<T> asList = Arrays.asList(t3, t4);

		assertThat(list.get(0)).isEqualTo(t1);

		list.addAll(0, asList);

		// verify insertion order
		assertThat(list.get(0)).isEqualTo(t3);
		assertThat(list.get(1)).isEqualTo(t4);
	}

	@Test
	void addAllIndexCollectionTail() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();

		Collections.addAll(list, t1, t2);

		List<T> asList = Arrays.asList(t3, t4);

		assertThat(list.get(0)).isEqualTo(t1);
		assertThat(list.addAll(2, asList)).isTrue();

		// verify insertion order
		assertThat(list.get(2)).isEqualTo(t3);
		assertThat(list.get(3)).isEqualTo(t4);
	}

	@Test
	void addAllIndexCollectionMiddle() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();

		Collections.addAll(list, t1, t2);

		List<T> asList = Arrays.asList(t3, t4);

		assertThat(list.get(0)).isEqualTo(t1);
		assertThatIllegalArgumentException().isThrownBy(() -> list.addAll(1, asList));
	}

	@Test // DATAREDIS-1196
	@EnabledOnCommand("LPOS")
	void testIndexOfObject() {

		T t1 = getT();
		T t2 = getT();

		assertThat(list.indexOf(t1)).isEqualTo(-1);
		list.add(t1);
		assertThat(list.indexOf(t1)).isEqualTo(0);

		assertThat(list.indexOf(t2)).isEqualTo(-1);
		list.add(t2);
		assertThat(list.indexOf(t2)).isEqualTo(1);
	}

	@Test
	void testOffer() {

		T t1 = getT();

		assertThat(list.offer(t1)).isTrue();
		assertThat(list.get(0)).isEqualTo(t1);
	}

	@Test
	void testPeek() {

		assertThat(list.peek()).isNull();

		T t1 = getT();

		list.add(t1);

		assertThat(list.peek()).isEqualTo(t1);

		list.clear();

		assertThat(list.peek()).isNull();
	}

	@Test
	void testElement() {

		assertThatExceptionOfType(NoSuchElementException.class).isThrownBy(list::element);

		T t1 = getT();

		list.add(t1);
		assertThat(list.element()).isEqualTo(t1);

		list.clear();
		assertThatExceptionOfType(NoSuchElementException.class).isThrownBy(list::element);
	}

	@Test
	void testPop() {
		testPoll();
	}

	@Test
	void testPoll() {

		assertThat(list.poll()).isNull();

		T t1 = getT();

		list.add(t1);

		assertThat(list.poll()).isEqualTo(t1);
		assertThat(list.poll()).isNull();
	}

	@Test
	void testPollTimeout() throws InterruptedException {

		T t1 = getT();
		list.add(t1);
		assertThat(list.poll(1, TimeUnit.MILLISECONDS)).isEqualTo(t1);
	}

	@Test
	void testRemove() {

		assertThatExceptionOfType(NoSuchElementException.class).isThrownBy(list::remove);

		T t1 = getT();

		list.add(t1);

		assertThat(list.remove()).isEqualTo(t1);
		assertThatExceptionOfType(NoSuchElementException.class).isThrownBy(list::remove);
	}

	@Test // GH-3489
	void testRemoveAll() {

		assumeThat(factory).isNotInstanceOf(RawObjectFactory.class);

		T t1 = getT();
		T t2 = getT();

		Collections.addAll(list, t1, t1, t2);

		assertThat(list.removeAll(List.of(t1))).isTrue();
		assertThat(list).hasSize(1);
	}

	@Test // GH-2039
	@EnabledOnCommand("LMOVE")
	@SuppressWarnings("unchecked")
	void testMoveFirstTo() {

		RedisList<T> target = new DefaultRedisList<T>(template.boundListOps(collection.getKey() + ":target"));

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(list, t1, t2, t3);

		assertThat(list.moveFirstTo(target, RedisListCommands.Direction.first())).isEqualTo(t1);
		assertThat(list.moveFirstTo(target, RedisListCommands.Direction.first())).isEqualTo(t2);
		assertThat(list.moveFirstTo(target, RedisListCommands.Direction.last())).isEqualTo(t3);
		assertThat(list).isEmpty();
		assertThat(target).hasSize(3).containsSequence(t2, t1, t3);
	}

	@Test // GH-2039
	@EnabledOnCommand("LMOVE")
	@SuppressWarnings("unchecked")
	void testMoveLastTo() {

		RedisList<T> target = new DefaultRedisList<T>(template.boundListOps(collection.getKey() + ":target"));

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(list, t1, t2, t3);

		assertThat(list.moveLastTo(target, RedisListCommands.Direction.first())).isEqualTo(t3);
		assertThat(list.moveLastTo(target, RedisListCommands.Direction.first())).isEqualTo(t2);
		assertThat(list.moveLastTo(target, RedisListCommands.Direction.last())).isEqualTo(t1);
		assertThat(list).isEmpty();
		assertThat(target).hasSize(3).containsSequence(t2, t3, t1);
	}

	@Test
	void testRange() {

		T t1 = getT();
		T t2 = getT();

		assertThat(list.range(0, -1)).isEmpty();

		Collections.addAll(list, t1, t2);

		assertThat(list.range(0, -1)).hasSize(2);
		assertThat(list.range(0, 0).get(0)).isEqualTo(t1);
		assertThat(list.range(1, 1).get(0)).isEqualTo(t2);
	}

	@Test
	void testRemoveIndex() {
		assertThatExceptionOfType(UnsupportedOperationException.class).isThrownBy(() -> list.remove(0));
	}

	@Test
	void testSet() {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.set(0, t1);

		assertThat(list.set(0, t2)).isEqualTo(t1);
		assertThat(list.get(0)).isEqualTo(t2);
	}

	@Test
	void testTrim() {

		T t1 = getT();
		T t2 = getT();

		assertThat(list.trim(0, 0)).isEmpty();

		Collections.addAll(list, t1, t2);

		assertThat(list).hasSize(2);
		assertThat(list.trim(0L, 0L)).hasSize(1);
		assertThat(list).hasSize(1);
		assertThat(list.get(0)).isEqualTo(t1);
		assertThat(list).hasSize(1);
	}

	@SuppressWarnings("unchecked")
	@Test
	void testCappedCollection() {

		RedisList<T> cappedList = new DefaultRedisList<T>(template.boundListOps(collection.getKey() + ":capped"), 1);

		T first = getT();

		cappedList.offer(first);

		assertThat(cappedList).hasSize(1);

		cappedList.add(getT());

		assertThat(cappedList).hasSize(1);

		T last = getT();

		cappedList.add(last);
		assertThat(cappedList).hasSize(1);
		assertThat(cappedList.get(0)).isEqualTo(first);
	}

	@Test
	void testAddFirst() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Arrays.asList(t1, t2, t3).forEach(this.list::addFirst);

		Iterator<T> iterator = list.iterator();

		assertThat(iterator.next()).isEqualTo(t3);
		assertThat(iterator.next()).isEqualTo(t2);
		assertThat(iterator.next()).isEqualTo(t1);
	}

	@Test
	void testAddLast() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Arrays.asList(t1, t2, t3).forEach(this.list::addLast);

		Iterator<T> iterator = list.iterator();

		assertThat(iterator.next()).isEqualTo(t1);
		assertThat(iterator.next()).isEqualTo(t2);
		assertThat(iterator.next()).isEqualTo(t3);
	}

	@Test
	void testDescendingIterator() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		list.add(t1);
		list.add(t2);
		list.add(t3);

		Iterator<T> iterator = list.descendingIterator();

		assertThat(iterator.next()).isEqualTo(t3);
		assertThat(iterator.next()).isEqualTo(t2);
		assertThat(iterator.next()).isEqualTo(t1);
	}

	@Test // GH-2602
	void testListIteratorAddNextPreviousIsCorrect() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		ListIterator<T> listIterator = this.list.listIterator();

		assertThat(listIterator).isNotNull();

		Arrays.asList(t1, t2, t3).forEach(listIterator::add);

		assertThat(this.list).containsExactly(t1, t2, t3);
		assertThat(listIterator.hasNext()).isFalse();
		assertThat(listIterator.hasPrevious()).isTrue();
		assertThat(listIterator.previous()).isEqualTo(t3);
		assertThat(listIterator.previous()).isEqualTo(t2);
		assertThat(listIterator.previous()).isEqualTo(t1);
		assertThat(listIterator.hasPrevious()).isFalse();
		assertThat(listIterator.hasNext()).isTrue();
		assertThat(listIterator.next()).isEqualTo(t1);
		assertThat(listIterator.next()).isEqualTo(t2);
		assertThat(listIterator.next()).isEqualTo(t3);
		assertThat(listIterator.hasNext()).isFalse();
		assertThat(listIterator.hasPrevious()).isTrue();
	}

	@Test // GH-2602
	public void testListIteratorSetIsCorrect() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();
		T t5 = getT();

		Collections.addAll(this.list, t1, t2, t3, t2, t5);

		assertThat(this.list).containsExactly(t1, t2, t3, t2, t5);

		ListIterator<T> listIterator = this.list.listIterator();

		int index = 0;

		while (listIterator.hasNext()) {
			listIterator.next();
			if (index++ == 3) {
				listIterator.set(t4);
			}
		}

		assertThat(this.list).containsExactly(t1, t2, t3, t4, t5);
	}

	@Test // GH-3529
	void testListIteratorRemoveAfterPreviousDoesNotSkipElements() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();

		Collections.addAll(this.list, t1, t2, t3, t4);

		ListIterator<T> listIterator = this.list.listIterator(4);

		assertThat(listIterator.previous()).isEqualTo(t4);
		assertThat(listIterator.previous()).isEqualTo(t3);

		listIterator.remove();

		assertThat(listIterator.nextIndex()).isEqualTo(2);
		assertThat(listIterator.previous()).isEqualTo(t2);
		assertThat(listIterator.previous()).isEqualTo(t1);
		assertThat(this.list).containsExactly(t1, t2, t4);
	}

	@Test // GH-3529
	void testListIteratorRemoveAfterNextKeepsPosition() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		Collections.addAll(this.list, t1, t2, t3);

		ListIterator<T> listIterator = this.list.listIterator();

		assertThat(listIterator.next()).isEqualTo(t1);
		assertThat(listIterator.next()).isEqualTo(t2);

		listIterator.remove();

		assertThat(listIterator.nextIndex()).isEqualTo(1);
		assertThat(listIterator.next()).isEqualTo(t3);
		assertThat(this.list).containsExactly(t1, t3);
	}

	@Test
	void testDrainToCollectionWithMaxElements() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		list.add(t1);
		list.add(t2);
		list.add(t3);

		List<T> c = new ArrayList<>();

		list.drainTo(c, 2);

		assertThat(list).hasSize(1).contains(t3);
		assertThat(c).hasSize(2).contains(t1, t2);
	}

	@Test
	void testDrainToCollection() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		list.add(t1);
		list.add(t2);
		list.add(t3);

		List<T> c = new ArrayList<>();

		list.drainTo(c);

		assertThat(list).isEmpty();
		assertThat(c).hasSize(3).contains(t1, t2, t3);
	}

	@Test
	void testGetFirst() {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.add(t2);

		assertThat(list.getFirst()).isEqualTo(t1);
	}

	@Test
	void testLast() {
		testAdd();
	}

	@Test
	void testOfferFirst() {
		testAddFirst();
	}

	@Test
	void testOfferLast() {
		testAddLast();
	}

	@Test
	void testPeekFirst() {
		testPeek();
	}

	@Test
	void testPeekLast() {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.add(t2);

		assertThat(list.peekLast()).isEqualTo(t2);
		assertThat(list).hasSize(2);
	}

	@Test
	void testPollFirst() {
		testPoll();
	}

	@Test
	void testPollLast() {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.add(t2);

		T last = list.pollLast();

		assertThat(last).isEqualTo(t2);
		assertThat(list).hasSize(1).contains(t1);
	}

	@Test
	void testPollLastTimeout() throws InterruptedException {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.add(t2);

		T last = list.pollLast(1, TimeUnit.MILLISECONDS);

		assertThat(last).isEqualTo(t2);
		assertThat(list).hasSize(1).contains(t1);
	}

	@Test
	void testPut() {
		testOffer();
	}

	@Test // GH-3464
	void testPutFirst() throws InterruptedException {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		list.putFirst(t1);
		list.putFirst(t2);
		list.putFirst(t3);

		assertThat(list).containsExactly(t3, t2, t1);
	}

	@Test
	void testPutLast() {
		testPut();
	}

	@Test
	void testRemainingCapacity() {
		assertThat(list.remainingCapacity()).isEqualTo(Integer.MAX_VALUE);
	}

	@Test
	void testRemoveFirst() {
		testPop();
	}

	@Test
	void testRemoveFirstOccurrence() {
		testRemove();
	}

	@Test
	void testRemoveLast() {
		testPollLast();
	}

	@Test
	void testRmoveLastOccurrence() {

		T t1 = getT();
		T t2 = getT();

		list.add(t1);
		list.add(t2);
		list.add(t1);
		list.add(t2);
		list.removeLastOccurrence(t2);

		assertThat(list).hasSize(3).containsExactly(t1, t2, t1);
	}

	@Test
	void testTake() {
		testPoll();
	}

	@Test
	void testTakeFirst() {
		testTake();
	}

	@Test
	void testTakeLast() {
		testPollLast();
	}

	@Test // DATAREDIS-1196
	@EnabledOnCommand("LPOS")
	void lastIndexOf() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();

		list.add(t1);
		list.add(t2);
		list.add(t1);
		list.add(t3);

		assertThat(list.lastIndexOf(t1)).isEqualTo(2);
	}

	@Test // GH-2602
	void testReversed() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		assertThat(this.list).containsExactly(elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList).isNotNull();
		assertThat(reversedList).isNotSameAs(this.list);
		assertThat(reversedList).hasSameSizeAs(this.list);
		assertThat(reversedList).containsExactly(elementThree, elementTwo, elementOne);
		assertThat(reversedList.reversed()).isEqualTo(this.list);
	}

	@Test // GH-3489
	void testReversedRemoveAll() {

		assumeThat(factory).isNotInstanceOf(RawObjectFactory.class);

		T t1 = getT();
		T t2 = getT();

		Collections.addAll(this.list, t2, t1, t2);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.removeAll(List.of(t2))).isTrue();
		assertThat(reversedList).containsExactly(t1);
	}

	@Test // GH-3489
	void testReversedRetainAll() {

		assumeThat(factory).isNotInstanceOf(RawObjectFactory.class);

		T t1 = getT();
		T t2 = getT();

		Collections.addAll(this.list, t2, t1, t2);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.retainAll(List.of(t1))).isTrue();
		assertThat(reversedList).containsExactly(t1);
	}

	@Test // // GH-2602
	public void testReversedListIterator() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();
		T elementFour = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree, elementFour);

		assertThat(this.list).containsExactly(elementOne, elementTwo, elementThree, elementFour);

		List<T> expectedList = Arrays.asList(elementFour, elementThree, elementTwo, elementOne);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList).containsExactly(elementFour, elementThree, elementTwo, elementOne);

		Iterator<T> reversedListIterator = reversedList.iterator();

		assertThat(reversedListIterator).isNotNull();
		assertThat(reversedListIterator).hasNext();

		int index = -1;

		while (reversedListIterator.hasNext()) {
			assertThat(reversedListIterator.next()).isEqualTo(expectedList.get(++index));
			if (index == 1) {
				reversedListIterator.remove();
			}
		}

		assertThat(reversedList).containsExactly(elementFour, elementTwo, elementOne);

		RedisList<T> reorderedList = reversedList.reversed();

		assertThat(reorderedList).isEqualTo(this.list);
		assertThat(reorderedList).hasSameSizeAs(reversedList);
		assertThat(reorderedList).containsExactly(elementOne, elementTwo, elementFour);
	}

	@Test // GH-3529
	void testReversedIteratorRemoveWhileIterating() {

		T t1 = getT();
		T t2 = getT();
		T t3 = getT();
		T t4 = getT();

		Collections.addAll(this.list, t1, t2, t3, t4);

		RedisList<T> reversedList = this.list.reversed();
		Iterator<T> iterator = reversedList.iterator();

		int count = 0;

		while (iterator.hasNext()) {
			iterator.next();
			if (count++ < 3) {
				iterator.remove();
			}
		}

		assertThat(count).isEqualTo(4);

		assertThat(reversedList).containsExactly(t1);
		assertThat(this.list).containsExactly(t1);
	}

	@Test // GH-2602
	void testReversedWithAddFirst() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo);

		RedisList<T> reversedList = this.list.reversed();

		reversedList.addFirst(elementThree);

		assertThat(reversedList).containsExactly(elementThree, elementTwo, elementOne);

		RedisList<T> reorderedList = reversedList.reversed();

		assertThat(reorderedList).containsExactly(elementOne, elementTwo, elementThree);
	}

	@Test // GH-2602
	void testReversedWithAddLast() {

		T elementZero = getT();
		T elementOne = getT();
		T elementTwo = getT();

		Collections.addAll(this.list, elementOne, elementTwo);

		assertThat(this.list).containsExactly(elementOne, elementTwo);

		RedisList<T> reversedList = this.list.reversed();

		reversedList.addLast(elementZero);

		assertThat(reversedList).containsExactly(elementTwo, elementOne, elementZero);

		RedisList<T> reorderedList = reversedList.reversed();

		assertThat(reorderedList).containsExactly(elementZero, elementOne, elementTwo);
	}

	@Test // GH-3464
	void testReversedWithPutLast() throws InterruptedException {

		T elementZero = getT();
		T elementOne = getT();
		T elementTwo = getT();

		Collections.addAll(this.list, elementOne, elementTwo);

		RedisList<T> reversedList = this.list.reversed();

		reversedList.putLast(elementZero);

		assertThat(reversedList).containsExactly(elementTwo, elementOne, elementZero);
		assertThat(this.list).containsExactly(elementZero, elementOne, elementTwo);
	}

	@Test // GH-2602
	void testReversedWithRemoveFirst() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList).containsExactly(elementThree, elementTwo, elementOne);
		assertThat(reversedList.removeFirst()).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementTwo, elementOne);

		RedisList<T> reorderedList = reversedList.reversed();

		assertThat(reorderedList).containsExactly(elementOne, elementTwo);
	}

	@Test // GH-2602
	void testReversedWithRemoveLast() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList).containsExactly(elementThree, elementTwo, elementOne);
		assertThat(reversedList.removeLast()).isEqualTo(elementOne);
		assertThat(reversedList).containsExactly(elementThree, elementTwo);

		RedisList<T> reorderedList = reversedList.reversed();

		assertThat(reorderedList).containsExactly(elementTwo, elementThree);
	}

	@Test // GH-3458
	void testReversedWithPeek() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.peek()).isEqualTo(elementThree);
		assertThat(reversedList.element()).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementThree, elementTwo, elementOne);
	}

	@Test // GH-3458
	void testReversedWithPoll() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.poll()).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementTwo, elementOne);
		assertThat(this.list).containsExactly(elementOne, elementTwo);
	}

	@Test // GH-3458
	void testReversedWithPollTimeout() throws InterruptedException {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.poll(1, TimeUnit.MILLISECONDS)).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementTwo, elementOne);
	}

	@Test // GH-3458
	void testReversedWithPop() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.pop()).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementTwo, elementOne);
	}

	@Test // GH-3458
	void testReversedWithRemove() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.remove()).isEqualTo(elementThree);
		assertThat(reversedList).containsExactly(elementTwo, elementOne);
	}

	@Test // GH-3458
	void testReversedWithDrainTo() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree);

		List<T> drained = new ArrayList<>();

		assertThat(this.list.reversed().drainTo(drained)).isEqualTo(3);
		assertThat(drained).containsExactly(elementThree, elementTwo, elementOne);
		assertThat(this.list).isEmpty();
	}

	@Test // GH-3461
	void testReversedWithRange() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();
		T elementFour = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree, elementFour);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.range(0, 1)).containsExactly(elementFour, elementThree);
		assertThat(reversedList.range(1, -1)).containsExactly(elementThree, elementTwo, elementOne);
		assertThat(reversedList.range(0, -1)).containsExactly(elementFour, elementThree, elementTwo, elementOne);
		assertThat(reversedList.range(0, 100)).containsExactly(elementFour, elementThree, elementTwo, elementOne);
		assertThat(reversedList.range(-100, 1)).containsExactly(elementFour, elementThree);
	}

	@Test // GH-3461
	void testReversedWithTrim() {

		T elementOne = getT();
		T elementTwo = getT();
		T elementThree = getT();
		T elementFour = getT();

		Collections.addAll(this.list, elementOne, elementTwo, elementThree, elementFour);

		RedisList<T> reversedList = this.list.reversed();

		assertThat(reversedList.trim(0, 2)).containsExactly(elementFour, elementThree, elementTwo);
		assertThat(reversedList.trim(-2L, -1L)).containsExactly(elementThree, elementTwo);
		assertThat(this.list).containsExactly(elementTwo, elementThree);

		assertThat(reversedList.trim(-100, 0)).containsExactly(elementThree);
		assertThat(this.list).containsExactly(elementThree);
	}

	@SuppressWarnings("unused")
	private static String toString(List<?> list) {

		StringBuilder stringBuilder = new StringBuilder("[");

		boolean comma = false;

		for (Object element : list) {
			stringBuilder.append(comma ? ", " : "").append(element);
			comma = true;
		}

		return stringBuilder.append("]").toString();
	}
}
