package org.apache.storm.utils.llm;

import org.apache.storm.utils.VersionedStore;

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

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_09_CoT.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.
class VersionedStoreLLMCoTTest {

    @TempDir
    Path tempDir;

    private VersionedStore store;

    @BeforeEach
    void setUp() throws IOException {
        store = new VersionedStore(tempDir.toString(), true);
    }

    /**
     * Creates a completed version.
     *
     * A completed version requires:
     * 1. A version file or directory.
     * 2. A corresponding ".version" marker file.
     */
    private void createCompletedVersion(long version)
            throws IOException {

        Path versionPath = tempDir.resolve(
                Long.toString(version)
        );

        Path markerPath = tempDir.resolve(
                version + ".version"
        );

        Files.createFile(versionPath);
        Files.createFile(markerPath);
    }

    /**
     * Test 1: Basic functionality of getAllVersions().
     *
     * Verifies that completed versions are returned
     * in descending numerical order.
     */
    @Test
    void testGetAllVersionsReturnsDescendingOrder()
            throws IOException {

        createCompletedVersion(10L);
        createCompletedVersion(30L);
        createCompletedVersion(20L);

        List<Long> expected = Arrays.asList(
                30L, 20L, 10L
        );

        List<Long> actual = store.getAllVersions();

        assertEquals(
                expected,
                actual,
                "Versions should be sorted from newest to oldest"
        );
    }

    /**
     * Test 2: Basic functionality of mostRecentVersion(maxVersion).
     *
     * Verifies that the method returns the highest
     * completed version not exceeding the specified limit.
     */
    @Test
    void testMostRecentVersionReturnsHighestEligibleVersion()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(250L);

        assertEquals(
                Long.valueOf(200L),
                result,
                "The highest version <= 250 should be 200"
        );
    }

    /**
     * Test 3: Empty store.
     *
     * getAllVersions() should return an empty list
     * when no versions exist.
     */
    @Test
    void testGetAllVersionsWithEmptyStore()
            throws IOException {

        List<Long> result = store.getAllVersions();

        assertNotNull(
                result,
                "The returned list should not be null"
        );

        assertTrue(
                result.isEmpty(),
                "An empty store should return an empty list"
        );

        assertEquals(
                Collections.emptyList(),
                result
        );
    }

    /**
     * Test 4: Incomplete versions and unrelated files.
     *
     * Verifies that:
     * - Versions without marker files are ignored.
     * - Marker files without version files are ignored.
     * - Unrelated files are ignored.
     * - Valid completed versions are included.
     */
    @Test
    void testGetAllVersionsIgnoresIncompleteVersions()
            throws IOException {

        // Valid completed versions
        createCompletedVersion(10L);
        createCompletedVersion(30L);

        // Version without a completion marker
        Files.createFile(
                tempDir.resolve("50")
        );

        // Completion marker without a version file
        Files.createFile(
                tempDir.resolve("40.version")
        );

        // Unrelated file
        Files.createFile(
                tempDir.resolve("readme.txt")
        );

        List<Long> result = store.getAllVersions();

        assertEquals(
                Arrays.asList(30L, 10L),
                result,
                "Only completed versions should be returned"
        );

        assertFalse(
                result.contains(50L),
                "Incomplete version 50 must be ignored"
        );

        assertFalse(
                result.contains(40L),
                "Orphaned marker 40.version must be ignored"
        );
    }

    /**
     * Test 5: Malformed version identifier.
     *
     * A marker with a nonnumeric version identifier
     * and an existing backing file should trigger
     * a RuntimeException.
     */
    @Test
    void testGetAllVersionsWithInvalidVersionIdentifier()
            throws IOException {

        // Create a backing file with an invalid version name
        Files.createFile(
                tempDir.resolve("invalid")
        );

        // Create its corresponding completion marker
        Files.createFile(
                tempDir.resolve("invalid.version")
        );

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> store.getAllVersions(),
                "An invalid completed version should throw"
                        + " RuntimeException"
        );

        assertTrue(
                exception.getMessage().contains(
                        "is not a valid version"
                ),
                "The exception should explain that the"
                        + " version identifier is invalid"
        );
    }

    /**
     * Test 6: Nonexistent root directory.
     *
     * The implementation treats a null result from
     * File.listFiles() as an empty directory listing.
     */
    @Test
    void testGetAllVersionsWithNonexistentRoot()
            throws IOException {

        Path nonexistentRoot = tempDir.resolve(
                "missing-directory"
        );

        assertFalse(
                Files.exists(nonexistentRoot)
        );

        VersionedStore missingStore = new VersionedStore(
                nonexistentRoot.toString(),
                false
        );

        List<Long> result = assertDoesNotThrow(
                () -> missingStore.getAllVersions()
        );

        assertNotNull(result);

        assertTrue(
                result.isEmpty(),
                "A nonexistent root should produce"
                        + " an empty version list"
        );
    }

    /**
     * Test 7: mostRecentVersion() with an empty store.
     *
     * The method should return null when no
     * completed versions exist.
     */
    @Test
    void testMostRecentVersionWithEmptyStore()
            throws IOException {

        Long result = store.mostRecentVersion(100L);

        assertNull(
                result,
                "An empty store should return null"
        );
    }

    /**
     * Test 8: Version boundary conditions.
     *
     * Verifies behavior when maxVersion is:
     * - Smaller than every stored version.
     * - Exactly equal to a stored version.
     * - Between two stored versions.
     * - Greater than every stored version.
     */
    @Test
    void testMostRecentVersionBoundaryConditions()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        // No eligible version
        assertNull(
                store.mostRecentVersion(99L),
                "No version should qualify below 100"
        );

        // Exact match with the oldest version
        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(100L),
                "An exact boundary match should be included"
        );

        // Between two existing versions
        assertEquals(
                Long.valueOf(200L),
                store.mostRecentVersion(250L),
                "The highest eligible version should be 200"
        );

        // Exact match with the newest version
        assertEquals(
                Long.valueOf(300L),
                store.mostRecentVersion(300L),
                "The newest version should be included"
        );

        // Limit greater than all versions
        assertEquals(
                Long.valueOf(300L),
                store.mostRecentVersion(1000L),
                "The newest version should be returned"
        );
    }

    /**
     * Test 9: Negative versions and extreme long values.
     *
     * Verifies:
     * - Correct descending ordering.
     * - Support for negative version numbers.
     * - Inclusive maximum-version comparison.
     * - Correct handling of Long.MIN_VALUE.
     * - Correct handling of Long.MAX_VALUE.
     */
    @Test
    void testNegativeAndExtremeVersionValues()
            throws IOException {

        createCompletedVersion(Long.MIN_VALUE);
        createCompletedVersion(-100L);
        createCompletedVersion(-1L);
        createCompletedVersion(0L);
        createCompletedVersion(1L);
        createCompletedVersion(Long.MAX_VALUE);

        List<Long> expected = Arrays.asList(
                Long.MAX_VALUE,
                1L,
                0L,
                -1L,
                -100L,
                Long.MIN_VALUE
        );

        // Verify descending numerical ordering
        assertEquals(
                expected,
                store.getAllVersions(),
                "Extreme and negative versions should"
                        + " be sorted correctly"
        );

        // Maximum possible version
        assertEquals(
                Long.valueOf(Long.MAX_VALUE),
                store.mostRecentVersion(Long.MAX_VALUE),
                "Long.MAX_VALUE should be included"
        );

        // Zero boundary
        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(0L),
                "Zero should be included"
        );

        // Negative boundary
        assertEquals(
                Long.valueOf(-1L),
                store.mostRecentVersion(-1L),
                "The highest eligible negative version"
                        + " should be returned"
        );

        // Between two negative versions
        assertEquals(
                Long.valueOf(-100L),
                store.mostRecentVersion(-50L),
                "The highest version <= -50 should be -100"
        );

        // Minimum possible version
        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(Long.MIN_VALUE),
                "Long.MIN_VALUE should be included"
        );
    }
}
