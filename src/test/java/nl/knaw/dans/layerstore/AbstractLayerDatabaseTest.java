/*
 * Copyright (C) 2024 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.layerstore;

import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.lib.util.PersistenceProviderImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;

import static nl.knaw.dans.layerstore.Item.Type;

/**
 * Base class for tests that require a {@link LayerDatabase} backed by a Dropwizard DAO test extension.
 *
 * Provides a fresh test directory through {@link AbstractTestWithTestDir} and initializes a {@link LayerDatabaseImpl} before each test method.
 * Subclasses can use the configured database fixture to test layer database behavior and higher-level components that depend on layer metadata
 * persistence.
 */
@ExtendWith(DropwizardExtensionsSupport.class)
public abstract class AbstractLayerDatabaseTest extends AbstractTestWithTestDir {
    protected final DAOTestExtension daoTestExtension = DAOTestExtension.newBuilder()
        .addEntityClass(ItemRecord.class)
        .build();
    protected LayerDatabase db;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        db = new LayerDatabaseImpl(new PersistenceProviderImpl<>(daoTestExtension.getSessionFactory(), ItemRecord.class));
    }

    /**
     * An action that may throw a checked exception, to be run in a transaction with {@link #inTransaction(TransactionalAction)}.
     */
    protected interface TransactionalAction {
        void run() throws Exception;
    }

    /**
     * Runs the action in a transaction, as a service does with a unit of work. Without a transaction, Hibernate does not flush deletes before the
     * next query, so those queries would still see the deleted records.
     *
     * @param action the action to run
     */
    protected void inTransaction(TransactionalAction action) {
        daoTestExtension.inTransaction(() -> {
            action.run();
            return null;
        });
    }

    protected ItemRecord addToDb(Long layerId, String path, Type type) {
        return daoTestExtension.inTransaction(() -> {
            var record = ItemRecord.builder()
                .layerId(layerId)
                .path(path)
                .type(type)
                .build();
            db.saveRecords(record);
            return record;
        });
    }
}
