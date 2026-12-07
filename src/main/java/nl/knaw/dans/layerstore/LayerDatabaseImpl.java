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

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.lib.util.PersistenceProvider;

import javax.persistence.TypedQuery;
import javax.persistence.criteria.CriteriaBuilder;
import javax.persistence.criteria.CriteriaQuery;
import javax.persistence.criteria.Predicate;
import javax.persistence.criteria.Root;
import javax.persistence.criteria.Subquery;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static nl.knaw.dans.layerstore.Item.Type;

/**
 * An implementation of {@link LayerDatabase} that uses a {@link PersistenceProvider} to store {@link ItemRecord}s.
 */
@AllArgsConstructor
@Slf4j
public class LayerDatabaseImpl implements LayerDatabase {
    private static final char LIKE_ESCAPE = '!';
    // Without a fetch size, the PostgreSQL driver reads the whole result into memory, also when it is streamed
    private static final String HINT_FETCH_SIZE = "org.hibernate.fetchSize";
    private static final int FETCH_SIZE = 1000;

    private PersistenceProvider<ItemRecord> persistenceProvider;

    @Override
    public void saveRecords(ItemRecord... records) {
        for (var record : records) {
            // If the record has no generatedId, then it is new, and we can persist it.
            if (record.getGeneratedId() == null) {
                persistenceProvider.persist(record);
            }
            // If the record has a generatedId, but it is not in the database, then it is new and we can persist it.
            else if (persistenceProvider.get(record.getGeneratedId()) == null) {
                persistenceProvider.persist(record);
            }
            else {
                // If the record has a generatedId, and it is in the database, then it is an existing record, and we must
                // merge the changes into the database.
                persistenceProvider.update(record);
            }
        }
    }

    @Override
    public void deleteRecordsById(long... id) {
        for (long i : id) {
            persistenceProvider.delete(persistenceProvider.get(i));
        }
    }

    @Override
    public List<Item> listDirectory(String directoryPath) throws IOException {
        directoryPath = preprocessDirectoryArgument(directoryPath);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        Predicate hasParentPath = cb.like(itemRecordRoot.get("path"), escapeLike(directoryPath) + "%", LIKE_ESCAPE);
        Predicate notSubdirectory = cb.notLike(itemRecordRoot.get("path"), escapeLike(directoryPath) + "%/%", LIKE_ESCAPE);
        Predicate notSamePath = cb.notEqual(itemRecordRoot.get("path"), directoryPath);
        cq.where(cb.and(hasParentPath, notSubdirectory, notSamePath));
        cq.orderBy(cb.asc(itemRecordRoot.get("path")), cb.desc(itemRecordRoot.get("layerId")));

        TypedQuery<ItemRecord> query = persistenceProvider.createQuery(cq);
        Map<String, ItemRecord> latestByPath = new LinkedHashMap<>();
        for (ItemRecord record : query.getResultList()) {
            latestByPath.putIfAbsent(record.getPath(), record);
        }
        return latestByPath.values().stream().map(ItemRecord::toItem).collect(Collectors.toList());
    }

    @Override
    public boolean directoryIsEmpty(String directoryPath) throws IOException {
        directoryPath = preprocessDirectoryArgument(directoryPath);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Boolean> cq = cb.createQuery(Boolean.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        Predicate hasParentPath = cb.like(itemRecordRoot.get("path"), escapeLike(directoryPath) + "%", LIKE_ESCAPE);
        String pathWithoutTrailingSlash = directoryPath.endsWith("/") ? directoryPath.substring(0, directoryPath.length() - 1) : directoryPath;
        Predicate notSamePath = cb.notEqual(itemRecordRoot.get("path"), pathWithoutTrailingSlash);
        cq.select(cb.literal(true)).where(cb.and(hasParentPath, notSamePath));
        TypedQuery<Boolean> query = persistenceProvider.createQuery(cq);
        return query.getResultStream().findFirst().isEmpty();
    }

    @Override
    public List<Item> listRecursive(String directoryPath) throws IOException {
        directoryPath = preprocessDirectoryArgument(directoryPath);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        Predicate hasParentPath = cb.like(itemRecordRoot.get("path"), escapeLike(directoryPath) + "%", LIKE_ESCAPE);
        Predicate notSamePath = cb.notEqual(itemRecordRoot.get("path"), directoryPath);
        cq.where(cb.and(hasParentPath, notSamePath));
        cq.orderBy(cb.asc(itemRecordRoot.get("path")), cb.desc(itemRecordRoot.get("layerId")));

        TypedQuery<ItemRecord> query = persistenceProvider.createQuery(cq);
        Map<String, ItemRecord> latestByPath = new LinkedHashMap<>();
        for (ItemRecord record : query.getResultList()) {
            latestByPath.putIfAbsent(record.getPath(), record);
        }
        return latestByPath.values().stream().map(ItemRecord::toItem).collect(Collectors.toList());
    }

    @Override
    public List<ItemRecord> addDirectory(long layerId, String path) {
        String[] pathComponents = getPathComponents(path);
        String currentPath = "";
        List<ItemRecord> newRecords = new ArrayList<>();

        for (String component : pathComponents) {
            currentPath = currentPath.isEmpty() ? component : currentPath + "/" + component;
            List<ItemRecord> records = getRecordsByPath(currentPath);
            if (records.stream().anyMatch(r -> r.getType() == Type.File)) {
                throw new IllegalArgumentException("Cannot add directory " + records.get(0).getPath() + " because it is already occupied by a file.");
            }
            var recordsInLayer = records.stream().filter(r -> r.getLayerId() == layerId).toList();
            if (recordsInLayer.isEmpty()) {
                ItemRecord newRecord = ItemRecord.builder()
                    .layerId(layerId)
                    .path(currentPath)
                    .type(Type.Directory)
                    .build();
                newRecords.add(newRecord);
                saveRecords(newRecord);
            }
        }
        return newRecords;
    }

    private String[] getPathComponents(String path) {
        String[] pathComponentsWithoutRoot = path.split("/");
        String[] pathComponents = new String[pathComponentsWithoutRoot.length + 1];
        pathComponents[0] = "";
        System.arraycopy(pathComponentsWithoutRoot, 0, pathComponents, 1, pathComponentsWithoutRoot.length);
        return pathComponents;
    }

    @Override
    public List<Long> findLayersContaining(String path) {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Long> cq = cb.createQuery(Long.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot.get("layerId")).where(cb.equal(itemRecordRoot.get("path"), path)).distinct(true);
        TypedQuery<Long> query = persistenceProvider.createQuery(cq);
        return query.getResultList();
    }

    @Override
    public List<ItemRecord> getRecordsByPath(String path) {
        log.debug("getRecordsByPath({})", path);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot).where(cb.equal(itemRecordRoot.get("path"), path));
        cq.orderBy(cb.desc(itemRecordRoot.get("layerId")));
        TypedQuery<ItemRecord> query = persistenceProvider.createQuery(cq);
        return query.getResultList();
    }

    @Override
    public List<ItemRecord> getRecordsUnder(String path) {
        checkNotRoot(path);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot).where(cb.or(
            cb.equal(itemRecordRoot.get("path"), path),
            cb.like(itemRecordRoot.get("path"), escapeLike(path) + "/%", LIKE_ESCAPE)));
        return persistenceProvider.createQuery(cq).getResultList();
    }

    @Override
    public List<Long> findLayersWithRecordsUnder(String path) {
        checkNotRoot(path);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Long> cq = cb.createQuery(Long.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot.get("layerId")).distinct(true).where(cb.or(
                cb.equal(itemRecordRoot.get("path"), path),
                cb.like(itemRecordRoot.get("path"), escapeLike(path) + "/%", LIKE_ESCAPE)))
            .orderBy(cb.asc(itemRecordRoot.get("layerId")));
        return persistenceProvider.createQuery(cq).getResultList();
    }

    @Override
    public boolean hasRecordsBelow(long layerId, String path) {
        checkNotRoot(path);
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Boolean> cq = cb.createQuery(Boolean.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(cb.literal(true)).where(cb.and(
            cb.equal(itemRecordRoot.get("layerId"), layerId),
            cb.like(itemRecordRoot.get("path"), escapeLike(path) + "/%", LIKE_ESCAPE)));
        return persistenceProvider.createQuery(cq).setMaxResults(1).getResultStream().findFirst().isPresent();
    }

    private static void checkNotRoot(String path) {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException("path must not be null or empty");
        }
    }

    /*
     * Escapes the wildcards of LIKE, so that a path containing '_' or '%' only matches itself.
     */
    private static String escapeLike(String value) {
        return value
            .replace(String.valueOf(LIKE_ESCAPE), String.valueOf(LIKE_ESCAPE) + LIKE_ESCAPE)
            .replace("%", LIKE_ESCAPE + "%")
            .replace("_", LIKE_ESCAPE + "_");
    }

    @Override
    public Stream<ItemRecord> getAllRecords() {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot);

        TypedQuery<ItemRecord> query = persistenceProvider.createQuery(cq);
        return query.getResultStream();
    }

    @Override
    public boolean existsPath(String path) {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Boolean> cq = cb.createQuery(Boolean.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(cb.literal(true)).where(cb.equal(itemRecordRoot.get("path"), path));
        TypedQuery<Boolean> query = persistenceProvider.createQuery(cq);
        return query.getResultStream().findFirst().orElse(false);
    }

    @Override
    public boolean existsPathLike(String pathPattern) {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Boolean> cq = cb.createQuery(Boolean.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(cb.literal(true)).where(cb.like(itemRecordRoot.get("path"), pathPattern));
        TypedQuery<Boolean> query = persistenceProvider.createQuery(cq);
        return query.getResultStream().findFirst().orElse(false);
    }

    @Override
    public List<Long> listLayerIds() {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<Long> cq = cb.createQuery(Long.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot.get("layerId")).distinct(true);
        TypedQuery<Long> query = persistenceProvider.createQuery(cq);
        return query.getResultList();
    }

    @Override
    public List<ItemRecord> getRecordsByLayerId(long layerId) {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemRecord> cq = cb.createQuery(ItemRecord.class);
        Root<ItemRecord> itemRecordRoot = cq.from(ItemRecord.class);
        cq.select(itemRecordRoot).where(cb.equal(itemRecordRoot.get("layerId"), layerId));
        TypedQuery<ItemRecord> query = persistenceProvider.createQuery(cq);
        return query.getResultList();
    }

    @Override
    public Stream<ItemLocation> streamLatestItemLocations(long upToLayerId, String path) {
        if (path == null) {
            throw new IllegalArgumentException("path must not be null");
        }
        var query = latestItemLocationsQuery(upToLayerId, true, (cb, root) -> path.isEmpty()
            ? cb.notEqual(root.get("path"), "")
            : cb.or(
            cb.equal(root.get("path"), path),
            cb.like(root.get("path"), escapeLike(path) + "/%", LIKE_ESCAPE)));
        return persistenceProvider.createQuery(query)
            .setHint(HINT_FETCH_SIZE, FETCH_SIZE)
            .getResultStream();
    }

    @Override
    public List<ItemLocation> getLatestItemLocationsInDirectory(long upToLayerId, String directoryPath) {
        if (directoryPath == null) {
            throw new IllegalArgumentException("directoryPath must not be null");
        }
        var prefix = directoryPath.isEmpty() ? "" : escapeLike(directoryPath) + "/";
        // "_%" (one or more characters) leaves out the directory itself, including the root, whose path is empty
        var query = latestItemLocationsQuery(upToLayerId, false, (cb, root) -> cb.and(
            cb.like(root.get("path"), prefix + "_%", LIKE_ESCAPE),
            cb.notLike(root.get("path"), prefix + "%/%", LIKE_ESCAPE)));
        return persistenceProvider.createQuery(query).getResultList();
    }

    /*
     * Selects the location of every record that matches the path predicate and is in the newest layer, not newer than upToLayerId, that has a record
     * for its path, ordered by path, or by layer id and then path.
     */
    private CriteriaQuery<ItemLocation> latestItemLocationsQuery(long upToLayerId, boolean orderByLayer,
        BiFunction<CriteriaBuilder, Root<ItemRecord>, Predicate> pathPredicate) {
        CriteriaBuilder cb = persistenceProvider.getCriteriaBuilder();
        CriteriaQuery<ItemLocation> cq = cb.createQuery(ItemLocation.class);
        Root<ItemRecord> root = cq.from(ItemRecord.class);

        Subquery<Long> newestLayer = cq.subquery(Long.class);
        Root<ItemRecord> other = newestLayer.from(ItemRecord.class);
        newestLayer.select(cb.max(other.<Long> get("layerId")))
            .where(cb.and(
                cb.equal(other.get("path"), root.get("path")),
                cb.le(other.<Long> get("layerId"), upToLayerId)));

        cq.select(cb.construct(ItemLocation.class, root.get("generatedId"), root.get("layerId"), root.get("path"), root.get("type")))
            .where(cb.and(
                pathPredicate.apply(cb, root),
                cb.equal(root.get("layerId"), newestLayer)));
        if (orderByLayer) {
            cq.orderBy(cb.asc(root.get("layerId")), cb.asc(root.get("path")));
        }
        else {
            cq.orderBy(cb.asc(root.get("path")));
        }
        return cq;
    }

    private String preprocessDirectoryArgument(String directoryPath) throws NoSuchFileException, NotDirectoryException {
        if (directoryPath == null) {
            throw new IllegalArgumentException("directoryPath must not be null");
        }

        if (!directoryPath.isBlank()) {
            var records = getRecordsByPath(directoryPath);
            if (records.isEmpty()) {
                throw new NoSuchFileException("No such directory: " + directoryPath);
            }
            if (records.stream().anyMatch(r -> r.getType() != Type.Directory)) {
                throw new NotDirectoryException("Not a directory: " + directoryPath);
            }
            // Add an ending slash to directoryPath if it doesn't have one yet.
            if (!directoryPath.endsWith("/")) {
                directoryPath += "/";
            }
        }
        return directoryPath;
    }

}
