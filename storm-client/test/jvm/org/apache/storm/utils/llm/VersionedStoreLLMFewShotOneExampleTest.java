package org.apache.storm.utils.llm;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.storm.utils.VersionedStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_05_FewShotOneExample.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.
class VersionedStoreLLMFewShotOneExampleTest {

    @TempDir
    Path workDir;

    @Test
    void getAllVersionsReturnsEmptyListWhenStoreIsEmpty() throws IOException {
        VersionedStore store = baseStore();

        assertTrue(store.getAllVersions().isEmpty());
    }

    @Test
    void getAllVersionsReturnsOneSucceededVersion() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5);

        assertEquals(List.of(5L), store.getAllVersions());
    }

    @Test
    void getAllVersionsReturnsMultipleVersionsInDescendingOrder() throws IOException {
        VersionedStore store = storeWithSucceededVersions(3, 10, 1, 7, 5);

        assertEquals(List.of(10L, 7L, 5L, 3L, 1L), store.getAllVersions());
    }

    @Test
    void getAllVersionsIgnoresUnfinishedVersionsAndOrphanTokens() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5, 10);

        createVersionWithContent(store, 15);

        Files.createFile(workDir.resolve("20.version"));

        assertEquals(List.of(10L, 5L), store.getAllVersions());
    }

    @Test
    void getAllVersionsIgnoresUnrelatedFilesAndDirectories() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5, 10);

        Files.createFile(workDir.resolve("random.txt"));
        Files.createFile(workDir.resolve("invalid.version"));
        Files.createDirectory(workDir.resolve("otherDirectory"));

        assertEquals(List.of(10L, 5L), store.getAllVersions());
    }

    @Test
    void getAllVersionsSupportsBoundaryAndNegativeVersionNumbers() throws IOException {
        VersionedStore store = storeWithSucceededVersions(
                Long.MIN_VALUE, -10, 0, 10, Long.MAX_VALUE);

        assertEquals(
                List.of(Long.MAX_VALUE, 10L, 0L, -10L, Long.MIN_VALUE),
                store.getAllVersions());
    }

    @Test
    void getAllVersionsThrowsForInvalidNumericVersionToken() throws IOException {
        VersionedStore store = baseStore();

        Files.createDirectory(workDir.resolve("invalid"));
        Files.createFile(workDir.resolve("invalid.version"));

        assertThrows(RuntimeException.class, store::getAllVersions);
    }

    @Test
    void mostRecentVersionReturnsNullWhenNoSucceededVersionExists() throws IOException {
        VersionedStore store = baseStore();

        assertNull(store.mostRecentVersion(100));

        createVersionWithContent(store, 10);
        Files.createFile(workDir.resolve("20.version"));

        assertNull(store.mostRecentVersion(100));
    }

    @Test
    void mostRecentVersionRespectsMaximumVersionBoundary() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5, 10, 15, 20);

        assertEquals(Long.valueOf(20), store.mostRecentVersion(25));
        assertEquals(Long.valueOf(20), store.mostRecentVersion(20));
        assertEquals(Long.valueOf(15), store.mostRecentVersion(19));
        assertEquals(Long.valueOf(15), store.mostRecentVersion(15));
        assertEquals(Long.valueOf(10), store.mostRecentVersion(14));
        assertEquals(Long.valueOf(10), store.mostRecentVersion(10));
        assertEquals(Long.valueOf(5), store.mostRecentVersion(9));
        assertEquals(Long.valueOf(5), store.mostRecentVersion(5));
        assertNull(store.mostRecentVersion(4));
        assertNull(store.mostRecentVersion(0));
        assertNull(store.mostRecentVersion(-1));
    }

    @Test
    void mostRecentVersionHandlesNegativeZeroAndExtremeBoundaries() throws IOException {
        VersionedStore store = storeWithSucceededVersions(
                Long.MIN_VALUE, -10, 0, 10, Long.MAX_VALUE);

        assertEquals(
                Long.valueOf(Long.MAX_VALUE),
                store.mostRecentVersion(Long.MAX_VALUE));

        assertEquals(
                Long.valueOf(10),
                store.mostRecentVersion(Long.MAX_VALUE - 1));

        assertEquals(
                Long.valueOf(0),
                store.mostRecentVersion(0));

        assertEquals(
                Long.valueOf(-10),
                store.mostRecentVersion(-1));

        assertEquals(
                Long.valueOf(-10),
                store.mostRecentVersion(-10));

        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(-11));

        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(Long.MIN_VALUE));
    }

    private VersionedStore baseStore() throws IOException {
        return new VersionedStore(workDir.toString(), false);
    }

    private VersionedStore storeWithSucceededVersions(long... versions)
            throws IOException {
        VersionedStore store = baseStore();

        for (long version : versions) {
            addSucceededVersion(store, version);
        }

        return store;
    }

    private static String createVersionWithContent(
            VersionedStore store, long version) throws IOException {
        String versionPath = store.createVersion(version);
        Files.createDirectory(Path.of(versionPath));
        return versionPath;
    }

    private static void addSucceededVersion(
            VersionedStore store, long version) throws IOException {
        store.succeedVersion(createVersionWithContent(store, version));
    }
}
