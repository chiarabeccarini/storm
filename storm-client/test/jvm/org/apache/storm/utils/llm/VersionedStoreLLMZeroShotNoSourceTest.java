package org.apache.storm.utils.llm;

import org.apache.storm.utils.VersionedStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_02_ZeroShotNoSource.
// Conversazione completa in docs/llm-raw.
// Usata la prima risposta. Modifica a mano: creata la cartella prima di succeedVersion.
public class VersionedStoreLLMZeroShotNoSourceTest {

    @TempDir
    Path tempDir;

    private VersionedStore store;

    @BeforeEach
    void setUp() throws IOException {
        store = new VersionedStore(
                tempDir.resolve("versioned-store").toString(), true);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (store != null) {
            store.cleanup(0);
        }
    }

    /**
     * Verifies that a newly initialized store contains no versions.
     */
    @Test
    void testGetAllVersionsInitiallyEmpty() throws IOException {
        List<Long> versions = store.getAllVersions();

        assertNotNull(versions);
        assertTrue(versions.isEmpty(),
                "A newly initialized store should contain no versions");
    }

    /**
     * Verifies that getAllVersions returns a single successfully
     * created version.
     */
    @Test
    void testGetAllVersionsWithSingleVersion() throws IOException {
        long version = 100L;

        String path = store.createVersion(version);
        Files.createDirectory(Path.of(path));
        store.succeedVersion(path);

        List<Long> versions = store.getAllVersions();

        assertEquals(Collections.singletonList(version), versions);
    }

    /**
     * Verifies that versions are returned in descending order,
     * regardless of their creation order.
     */
    @Test
    void testGetAllVersionsSortedDescending() throws IOException {
        long[] versionNumbers = {300L, 100L, 500L, 200L, 400L};

        for (long version : versionNumbers) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Arrays.asList(500L, 400L, 300L, 200L, 100L),
                versions,
                "Versions must be sorted from most recent to oldest");
    }

    /**
     * Verifies that deleting a version removes it from the list
     * of available versions.
     */
    @Test
    void testGetAllVersionsAfterDeletion() throws IOException {
        for (long version : new long[]{100L, 200L, 300L}) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        store.deleteVersion(200L);

        assertEquals(
                Arrays.asList(300L, 100L),
                store.getAllVersions(),
                "Deleted versions should not appear in getAllVersions");
    }

    /**
     * Verifies that a failed version is not reported as an
     * available successful version.
     */
    @Test
    void testGetAllVersionsExcludesFailedVersion() throws IOException {
        String successfulPath = store.createVersion(100L);
        Files.createDirectory(Path.of(successfulPath));
        store.succeedVersion(successfulPath);

        String failedPath = store.createVersion(200L);
        store.failVersion(failedPath);

        assertEquals(
                Collections.singletonList(100L),
                store.getAllVersions(),
                "Failed versions should not appear in the version list");
    }

    /**
     * Verifies that mostRecentVersion returns null when
     * no versions exist.
     */
    @Test
    void testMostRecentVersionWithEmptyStore() throws IOException {
        assertNull(
                store.mostRecentVersion(100L),
                "An empty store should have no most recent version");
    }

    /**
     * Verifies that mostRecentVersion selects the greatest version
     * that does not exceed the specified maximum.
     */
    @Test
    void testMostRecentVersionWithinMaximum() throws IOException {
        for (long version : new long[]{100L, 200L, 300L, 400L}) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        assertAll(
                () -> assertEquals(
                        Long.valueOf(100L),
                        store.mostRecentVersion(150L)),
                () -> assertEquals(
                        Long.valueOf(200L),
                        store.mostRecentVersion(250L)),
                () -> assertEquals(
                        Long.valueOf(300L),
                        store.mostRecentVersion(350L)),
                () -> assertEquals(
                        Long.valueOf(400L),
                        store.mostRecentVersion(450L))
        );
    }

    /**
     * Verifies that the maximum version boundary is inclusive.
     */
    @Test
    void testMostRecentVersionExactMaximumMatch() throws IOException {
        for (long version : new long[]{100L, 200L, 300L}) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        assertAll(
                () -> assertEquals(
                        Long.valueOf(100L),
                        store.mostRecentVersion(100L)),
                () -> assertEquals(
                        Long.valueOf(200L),
                        store.mostRecentVersion(200L)),
                () -> assertEquals(
                        Long.valueOf(300L),
                        store.mostRecentVersion(300L))
        );
    }

    /**
     * Verifies behavior when the maximum is smaller than
     * every available version.
     */
    @Test
    void testMostRecentVersionBelowOldestVersion() throws IOException {
        for (long version : new long[]{100L, 200L, 300L}) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        assertAll(
                () -> assertNull(
                        store.mostRecentVersion(99L),
                        "No version should match a maximum below the oldest"),
                () -> assertNull(
                        store.mostRecentVersion(0L),
                        "Zero should not match any positive version"),
                () -> assertNull(
                        store.mostRecentVersion(-1L),
                        "Negative maximum should not match positive versions"),
                () -> assertNull(
                        store.mostRecentVersion(Long.MIN_VALUE),
                        "Minimum long value should not match positive versions")
        );
    }

    /**
     * Verifies boundary conditions, deleted versions, and consistency
     * between getAllVersions and mostRecentVersion.
     */
    @Test
    void testMostRecentVersionBoundaryAndDeletion() throws IOException {
        long[] versionNumbers = {
                1L,
                100L,
                1000L,
                Long.MAX_VALUE
        };

        for (long version : versionNumbers) {
            String path = store.createVersion(version);
            Files.createDirectory(Path.of(path));
            store.succeedVersion(path);
        }

        assertEquals(
                Arrays.asList(
                        Long.MAX_VALUE, 1000L, 100L, 1L),
                store.getAllVersions());

        assertAll(
                () -> assertEquals(
                        Long.valueOf(Long.MAX_VALUE),
                        store.mostRecentVersion(Long.MAX_VALUE)),
                () -> assertEquals(
                        Long.valueOf(1000L),
                        store.mostRecentVersion(Long.MAX_VALUE - 1)),
                () -> assertEquals(
                        Long.valueOf(1L),
                        store.mostRecentVersion(1L)),
                () -> assertNull(
                        store.mostRecentVersion(0L))
        );

        store.deleteVersion(1000L);

        assertEquals(
                Arrays.asList(Long.MAX_VALUE, 100L, 1L),
                store.getAllVersions());

        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(1000L),
                "After deletion, the next eligible version should be returned");

        store.deleteVersion(Long.MAX_VALUE);

        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(Long.MAX_VALUE),
                "Deleted maximum version must not be returned");
    }
}
