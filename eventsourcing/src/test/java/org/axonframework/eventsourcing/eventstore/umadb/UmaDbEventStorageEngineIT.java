/*
 * Copyright (c) 2010-2026. Axon Framework
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.axonframework.eventsourcing.eventstore.umadb;

import io.umadb.client.UmaDbClient;
import org.axonframework.eventsourcing.eventstore.StorageEngineTestSuite;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Integration test suite validating the {@link UmaDbEventStorageEngine}.
 */
@Testcontainers
class UmaDbEventStorageEngineIT extends StorageEngineTestSuite<UmaDbEventStorageEngine> {

    private static final int UMA_DB_PORT = 50051;

    @SuppressWarnings("resource")
    @Container
    private static final GenericContainer<?> UMA_DB =
            new GenericContainer<>(DockerImageName.parse("umadb/umadb:latest"))
                    .withExposedPorts(UMA_DB_PORT);

    @Override
    protected UmaDbEventStorageEngine createStorageEngine() {
        if (!UMA_DB.isRunning()) {
            UMA_DB.start();
        }

        UmaDbClient client = UmaDbClient.builder()
                                        .withHost(UMA_DB.getHost())
                                        .withPort(UMA_DB.getMappedPort(UMA_DB_PORT))
                                        .build();

        return UmaDbEventStorageEngine.builder()
                                      .client(client)
                                      .build();
    }

    @Override
    protected ProcessingContext processingContext() {
        return null;
    }

    @Override
    protected void disposeStorageEngine(UmaDbEventStorageEngine engine) {
        engine.close();
    }

    @Override
    protected void tearDownSuite() {
        if (UMA_DB.isRunning()) {
            UMA_DB.stop();
        }
    }
}
