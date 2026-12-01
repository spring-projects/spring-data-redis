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
package org.springframework.data.redis.core;

import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Defines how {@link RedisTemplate} and {@link RedisConnectionUtils} participate in Spring-managed transactions.
 *
 * @author Moritz Halbritter
 * @since 4.3
 * @see RedisTemplate#setTransactionSupport(TransactionSupport)
 * @see org.springframework.transaction.support.TransactionSynchronizationManager#isActualTransactionActive()
 */
public enum TransactionSupport {

	/**
	 * Synchronize the Redis connection by joining an ongoing Redis transaction with the current Spring-managed
	 * transaction. For a read-write transaction, participate in an existing Redis transaction or start one with
	 * {@code MULTI}. Redis queues write commands. Read-only commands execute on a separate connection. Transaction
	 * synchronization issues {@code EXEC} after commit or {@code DISCARD} after rollback or if the transaction outcome is
	 * unknown.
	 */
	SYNCHRONIZED {

		@Override
		boolean isEnabled() {
			return true;
		}

		@Override
		boolean bindSynchronization() {
			return TransactionSynchronizationManager.isActualTransactionActive();
		}

	},

	/**
	 * Participate in an existing Redis transaction, for example one started with {@link #SYNCHRONIZED}. Execute commands
	 * non-transactionally if none exists.
	 */
	SUPPORTS {

		@Override
		boolean isEnabled() {
			return true;
		}

		@Override
		boolean bindSynchronization() {
			return false;
		}

	},

	/**
	 * Never join the Redis transaction and execute commands independently of the Spring-managed transaction. A
	 * {@link SessionCallback} can still use {@code MULTI} and {@code EXEC} explicitly.
	 */
	DISABLED {

		@Override
		boolean isEnabled() {
			return false;
		}

		@Override
		boolean bindSynchronization() {
			return false;
		}

	};

	/**
	 * Return {@literal true} if transaction support is enabled.
	 */
	abstract boolean isEnabled();

	/**
	 * Return {@literal true} whether to bind resources to
	 * {@link org.springframework.transaction.support.TransactionSynchronization}.
	 */
	abstract boolean bindSynchronization();

}
