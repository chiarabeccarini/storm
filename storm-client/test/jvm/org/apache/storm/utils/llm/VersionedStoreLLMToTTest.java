package org.apache.storm.utils.llm;

import org.apache.storm.utils.VersionedStore;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_10_ToT.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.
public class VersionedStoreLLMToTTest {

    @TempDir
    Path tempDir;

    private VersionedStore store;

    @BeforeEach
    void setUp() throws IOException {
        store = new VersionedStore(tempDir.toString(), true);
    }

    /**
     * Helper method to create a completed version.
     * A completed version requires both the version file
     * and its corresponding .version token file.
     */
    private void createCompletedVersion(long version)
            throws IOException {

        String versionPath = store.createVersion(version);

        Files.createFile(new File(versionPath).toPath());

        store.succeedVersion(versionPath);
    }

    // =====================================================
    // Tests for getAllVersions()
    // =====================================================

    /**
     * Expert 1 - Basic functionality.
     *
     * Verify that getAllVersions() returns all completed
     * versions sorted from newest to oldest.
     */
    @Test
    void testGetAllVersionsReturnsDescendingOrder()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(300L);
        createCompletedVersion(200L);

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Arrays.asList(300L, 200L, 100L),
                versions
        );
    }

    /**
     * Expert 2 - Empty store.
     *
     * Verify that getAllVersions() returns an empty list
     * when no versions exist.
     */
    @Test
    void testGetAllVersionsEmptyStore()
            throws IOException {

        List<Long> versions = store.getAllVersions();

        assertNotNull(versions);
        assertTrue(versions.isEmpty());
    }

    /**
     * Expert 3 - Incomplete versions.
     *
     * Verify that versions without a corresponding
     * .version token file are excluded.
     */
    @Test
    void testGetAllVersionsIgnoresIncompleteVersions()
            throws IOException {

        createCompletedVersion(100L);

        String incompletePath = store.createVersion(200L);

        Files.createFile(new File(incompletePath).toPath());

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Collections.singletonList(100L),
                versions
        );

        assertFalse(versions.contains(200L));
    }

    /**
     * Edge case - Orphan token files.
     *
     * Verify that a .version token file without its
     * corresponding version file is ignored.
     */
    @Test
    void testGetAllVersionsIgnoresOrphanTokenFiles()
            throws IOException {

        createCompletedVersion(100L);

        Files.createFile(
                tempDir.resolve("200.version")
        );

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Collections.singletonList(100L),
                versions
        );
    }

    /**
     * Exception scenario - Invalid version name.
     *
     * A non-numeric .version file with a corresponding
     * data file causes validateAndGetVersion() to throw
     * RuntimeException.
     */
    @Test
    void testGetAllVersionsThrowsForInvalidVersionName()
            throws IOException {

        Files.createFile(
                tempDir.resolve("invalid")
        );

        Files.createFile(
                tempDir.resolve("invalid.version")
        );

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> store.getAllVersions()
        );

        assertTrue(
                exception.getMessage()
                        .contains("is not a valid version")
        );
    }

    // =====================================================
    // Tests for mostRecentVersion(long maxVersion)
    // =====================================================

    /**
     * Expert 1 - Basic functionality.
     *
     * Verify that the method returns the newest version
     * that does not exceed maxVersion.
     */
    @Test
    void testMostRecentVersionReturnsLatestWithinLimit()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(250L);

        assertEquals(Long.valueOf(200L), result);
    }

    /**
     * Expert 2 - Empty store.
     *
     * Verify that mostRecentVersion() returns null
     * when no completed versions exist.
     */
    @Test
    void testMostRecentVersionReturnsNullForEmptyStore()
            throws IOException {

        Long result = store.mostRecentVersion(500L);

        assertNull(result);
    }

    /**
     * Expert 3 - Exact boundary.
     *
     * Verify that a version equal to maxVersion
     * is included in the search.
     */
    @Test
    void testMostRecentVersionExactBoundary()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(200L);

        assertEquals(Long.valueOf(200L), result);
    }

    /**
     * Edge case - Maximum version below all stored versions.
     *
     * Verify that null is returned when every stored
     * version exceeds maxVersion.
     */
    @Test
    void testMostRecentVersionReturnsNullWhenLimitTooLow()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(50L);

        assertNull(result);
    }

    /**
     * Edge case - Long boundaries.
     *
     * Verify correct behavior for negative versions,
     * zero, Long.MIN_VALUE, and Long.MAX_VALUE.
     *
     * Also verifies that incomplete versions are ignored
     * when determining the most recent version.
     */
    @Test
    void testMostRecentVersionHandlesLongBoundaries()
            throws IOException {

        createCompletedVersion(Long.MIN_VALUE);
        createCompletedVersion(-100L);
        createCompletedVersion(0L);
        createCompletedVersion(100L);
        createCompletedVersion(Long.MAX_VALUE);

        assertEquals(
                Long.valueOf(Long.MAX_VALUE),
                store.mostRecentVersion(Long.MAX_VALUE)
        );

        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(101L)
        );

        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(0L)
        );

        assertEquals(
                Long.valueOf(-100L),
                store.mostRecentVersion(-1L)
        );

        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(Long.MIN_VALUE)
        );

        store.deleteVersion(Long.MAX_VALUE);

        String incompletePath =
                store.createVersion(Long.MAX_VALUE);

        Files.createFile(
                new File(incompletePath).toPath()
        );

        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(Long.MAX_VALUE)
        );
    }
}
