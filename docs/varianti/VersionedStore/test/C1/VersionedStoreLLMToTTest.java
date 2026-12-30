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

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_10_ToT, sulla variante C1.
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
     * Creates a completed version by creating both:
     * 1. The version data file.
     * 2. The corresponding .version marker file.
     */
    private void createCompletedVersion(long version)
            throws IOException {

        Path dataFile = tempDir.resolve(
                Long.toString(version));

        Path markerFile = tempDir.resolve(
                version + ".version");

        Files.createFile(dataFile);
        Files.createFile(markerFile);
    }

    // =========================================================
    // Tests for getAllVersions()
    // =========================================================

    /**
     * Expert 1: Basic functionality.
     *
     * Verifies that getAllVersions() returns all completed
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
     * Expert 2: Empty store edge case.
     *
     * Verifies that an empty store returns an empty list
     * rather than null or an exception.
     */
    @Test
    void testGetAllVersionsWhenStoreIsEmpty()
            throws IOException {

        List<Long> versions = store.getAllVersions();

        assertNotNull(versions);
        assertTrue(versions.isEmpty());
        assertEquals(Collections.emptyList(), versions);
    }

    /**
     * Expert 3: Incomplete and unrelated files.
     *
     * Verifies that:
     * - A data file without a .version marker is ignored.
     * - A .version marker without its data file is ignored.
     * - Unrelated files are ignored.
     * - Completed versions are included.
     */
    @Test
    void testGetAllVersionsIgnoresIncompleteVersions()
            throws IOException {

        createCompletedVersion(100L);

        // Data file without completion marker.
        Files.createFile(tempDir.resolve("200"));

        // Completion marker without data file.
        Files.createFile(tempDir.resolve("300.version"));

        // Unrelated file.
        Files.createFile(tempDir.resolve("notes.txt"));

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Collections.singletonList(100L),
                versions
        );
    }

    /**
     * Edge case: Negative, zero, and maximum long versions.
     *
     * Verifies that valid numeric versions are recognized
     * and sorted correctly across the long value range.
     */
    @Test
    void testGetAllVersionsWithBoundaryValues()
            throws IOException {

        createCompletedVersion(-1L);
        createCompletedVersion(0L);
        createCompletedVersion(Long.MAX_VALUE);
        createCompletedVersion(Long.MIN_VALUE);

        List<Long> versions = store.getAllVersions();

        assertEquals(
                Arrays.asList(
                        Long.MAX_VALUE,
                        0L,
                        -1L,
                        Long.MIN_VALUE
                ),
                versions
        );
    }

    /**
     * Exception handling: Invalid version identifier.
     *
     * A nonnumeric .version marker with a matching data
     * file passes the existence check but fails during
     * version parsing.
     *
     * Expected exception: IllegalArgumentException.
     */
    @Test
    void testGetAllVersionsThrowsForInvalidVersion()
            throws IOException {

        Files.createFile(tempDir.resolve("invalid"));
        Files.createFile(
                tempDir.resolve("invalid.version"));

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> store.getAllVersions()
                );

        assertTrue(
                exception.getMessage()
                        .contains("is not a valid version")
        );
    }

    // =========================================================
    // Tests for mostRecentVersion(long maxVersion)
    // =========================================================

    /**
     * Expert 1: Basic functionality.
     *
     * Verifies that the method returns the newest
     * completed version not exceeding maxVersion.
     */
    @Test
    void testMostRecentVersionReturnsLatestEligibleVersion()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(250L);

        assertEquals(Long.valueOf(200L), result);
    }

    /**
     * Expert 2: No eligible version.
     *
     * Verifies that null is returned when all existing
     * versions exceed maxVersion.
     */
    @Test
    void testMostRecentVersionReturnsNullWhenNoEligibleVersion()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(50L);

        assertNull(result);
    }

    /**
     * Expert 3: Exact boundary match.
     *
     * Verifies that a version equal to maxVersion
     * is eligible because the comparison is <=.
     */
    @Test
    void testMostRecentVersionWithExactMatch()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(200L);
        createCompletedVersion(300L);

        Long result = store.mostRecentVersion(200L);

        assertEquals(Long.valueOf(200L), result);
    }

    /**
     * Edge cases: Empty store and negative version limits.
     *
     * Verifies that:
     * - An empty store returns null.
     * - Negative versions are supported.
     * - A negative maximum excludes larger versions.
     * - Long.MIN_VALUE is handled correctly.
     */
    @Test
    void testMostRecentVersionWithEmptyStoreAndNegativeLimits()
            throws IOException {

        // Empty store.
        assertNull(store.mostRecentVersion(100L));

        createCompletedVersion(-100L);
        createCompletedVersion(-50L);
        createCompletedVersion(0L);
        createCompletedVersion(100L);

        // Select the newest eligible negative version.
        assertEquals(
                Long.valueOf(-100L),
                store.mostRecentVersion(-75L)
        );

        // Exact negative match.
        assertEquals(
                Long.valueOf(-50L),
                store.mostRecentVersion(-50L)
        );

        // No version is <= Long.MIN_VALUE.
        assertNull(
                store.mostRecentVersion(Long.MIN_VALUE)
        );

        // Long.MAX_VALUE includes every stored version.
        assertEquals(
                Long.valueOf(100L),
                store.mostRecentVersion(Long.MAX_VALUE)
        );
    }

    /**
     * Exception handling: Invalid version identifier.
     *
     * mostRecentVersion(long) calls getAllVersions().
     *
     * Therefore, an invalid completed-version identifier
     * causes IllegalArgumentException to propagate.
     */
    @Test
    void testMostRecentVersionPropagatesInvalidVersionException()
            throws IOException {

        createCompletedVersion(100L);

        // Create an invalid completed-version pair.
        Files.createFile(tempDir.resolve("abc"));
        Files.createFile(tempDir.resolve("abc.version"));

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> store.mostRecentVersion(200L)
                );

        assertTrue(
                exception.getMessage()
                        .contains("is not a valid version")
        );
    }
}
