// ###Test START##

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

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt VersionedStore_04_ZeroShotDetailed, sulla variante C1.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.

public class VersionedStoreLLMZeroShotDetailedTest {

    @TempDir
    Path tempDir;

    private VersionedStore store;

    @BeforeEach
    void setUp() throws IOException {
        store = new VersionedStore(tempDir.toString(), true);
    }

    /**
     * Creates a completed version consisting of a data file
     * and its corresponding .version marker file.
     */
    private void createCompletedVersion(long version) throws IOException {
        Files.createFile(tempDir.resolve(Long.toString(version)));
        Files.createFile(tempDir.resolve(version + ".version"));
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence class:
     * - Empty store containing no files.
     *
     * Boundary:
     * - Zero available versions.
     *
     * Expected:
     * - Returns an empty, non-null list.
     */
    @Test
    void testGetAllVersionsEmptyStore() throws IOException {
        List<Long> versions = store.getAllVersions();

        assertNotNull(versions);
        assertTrue(versions.isEmpty());
        assertEquals(Collections.emptyList(), versions);
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence classes:
     * - Store containing exactly one completed version.
     * - Store containing multiple completed versions.
     *
     * Boundaries:
     * - One completed version.
     * - Long.MIN_VALUE and Long.MAX_VALUE.
     *
     * Expected:
     * - Every completed version is returned.
     * - Versions are ordered from greatest to smallest.
     */
    @Test
    void testGetAllVersionsSingleAndMultipleVersions() throws IOException {
        createCompletedVersion(10L);

        assertEquals(
                Collections.singletonList(10L),
                store.getAllVersions()
        );

        createCompletedVersion(5L);
        createCompletedVersion(20L);
        createCompletedVersion(0L);
        createCompletedVersion(-1L);
        createCompletedVersion(Long.MIN_VALUE);
        createCompletedVersion(Long.MAX_VALUE);

        List<Long> expected = Arrays.asList(
                Long.MAX_VALUE,
                20L,
                10L,
                5L,
                0L,
                -1L,
                Long.MIN_VALUE
        );

        assertEquals(expected, store.getAllVersions());
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence classes:
     * - Completed version with data and marker files.
     * - Unfinished version with only a data file.
     * - Orphan marker without its corresponding data file.
     * - Unrelated files.
     * - Files with similar but incorrect extensions.
     *
     * Expected:
     * - Only valid completed versions are returned.
     */
    @Test
    void testGetAllVersionsIgnoresIncompleteAndUnrelatedFiles()
            throws IOException {

        createCompletedVersion(100L);
        createCompletedVersion(50L);

        // Unfinished version: data exists, marker does not.
        Files.createFile(tempDir.resolve("200"));

        // Orphan marker: marker exists, data does not.
        Files.createFile(tempDir.resolve("300.version"));

        // Unrelated files.
        Files.createFile(tempDir.resolve("notes.txt"));
        Files.createFile(tempDir.resolve("400.version.bak"));
        Files.createFile(tempDir.resolve("500.version.tmp"));

        // Numeric data file with an incorrect marker extension.
        Files.createFile(tempDir.resolve("600"));
        Files.createFile(tempDir.resolve("600.VERSION"));

        assertEquals(
                Arrays.asList(100L, 50L),
                store.getAllVersions()
        );
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence classes:
     * - Valid numeric marker.
     * - Non-numeric marker with an existing matching data file.
     * - Empty numeric portion before the .version suffix.
     *
     * Error cases:
     * - Invalid version names cause IllegalArgumentException.
     *
     * Expected:
     * - Malformed completed-version markers are rejected.
     */
    @Test
    void testGetAllVersionsRejectsMalformedVersionNames()
            throws IOException {

        createCompletedVersion(10L);

        Files.createFile(tempDir.resolve("invalid"));
        Files.createFile(tempDir.resolve("invalid.version"));

        assertThrows(
                IllegalArgumentException.class,
                () -> store.getAllVersions()
        );

        Files.delete(tempDir.resolve("invalid"));
        Files.delete(tempDir.resolve("invalid.version"));

        // Empty numeric portion.
        Files.createFile(tempDir.resolve(".version"));

        assertThrows(
                IllegalArgumentException.class,
                () -> store.getAllVersions()
        );
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence classes:
     * - Numeric version within the long range.
     * - Numeric version greater than Long.MAX_VALUE.
     * - Numeric version smaller than Long.MIN_VALUE.
     *
     * Boundary values:
     * - 9223372036854775807 is valid.
     * - 9223372036854775808 is invalid.
     * - -9223372036854775808 is valid.
     * - -9223372036854775809 is invalid.
     *
     * Expected:
     * - Out-of-range numeric markers cause IllegalArgumentException.
     */
    @Test
    void testGetAllVersionsRejectsNumericOverflow()
            throws IOException {

        createCompletedVersion(Long.MAX_VALUE);
        createCompletedVersion(Long.MIN_VALUE);

        assertEquals(
                Arrays.asList(Long.MAX_VALUE, Long.MIN_VALUE),
                store.getAllVersions()
        );

        String aboveMaximum = "9223372036854775808";

        Files.createFile(tempDir.resolve(aboveMaximum));
        Files.createFile(tempDir.resolve(aboveMaximum + ".version"));

        assertThrows(
                IllegalArgumentException.class,
                () -> store.getAllVersions()
        );

        Files.delete(tempDir.resolve(aboveMaximum));
        Files.delete(tempDir.resolve(aboveMaximum + ".version"));

        String belowMinimum = "-9223372036854775809";

        Files.createFile(tempDir.resolve(belowMinimum));
        Files.createFile(tempDir.resolve(belowMinimum + ".version"));

        assertThrows(
                IllegalArgumentException.class,
                () -> store.getAllVersions()
        );
    }

    /**
     * getAllVersions()
     *
     * Object-state equivalence class:
     * - Store whose root directory does not exist.
     *
     * Expected:
     * - Returns an empty list because listDir() treats
     *   a null result from File.listFiles() as empty.
     */
    @Test
    void testGetAllVersionsNonexistentRootDirectory()
            throws IOException {

        Path missingRoot = tempDir.resolve("missing-directory");

        VersionedStore missingStore =
                new VersionedStore(missingRoot.toString(), false);

        assertFalse(Files.exists(missingRoot));

        List<Long> versions = missingStore.getAllVersions();

        assertNotNull(versions);
        assertTrue(versions.isEmpty());
    }

    /**
     * mostRecentVersion(long maxVersion)
     *
     * Parameter equivalence classes:
     * - Negative maximum.
     * - Zero maximum.
     * - Positive maximum.
     * - Long.MIN_VALUE.
     * - Long.MAX_VALUE.
     *
     * Object-state equivalence class:
     * - Empty store.
     *
     * Expected:
     * - Returns null regardless of maxVersion.
     */
    @Test
    void testMostRecentVersionEmptyStoreForAllBoundaryValues()
            throws IOException {

        long[] maximumValues = {
                Long.MIN_VALUE,
                -1L,
                0L,
                1L,
                Long.MAX_VALUE
        };

        for (long maxVersion : maximumValues) {
            assertNull(
                    store.mostRecentVersion(maxVersion),
                    "Expected null for empty store with maxVersion="
                            + maxVersion
            );
        }
    }

    /**
     * mostRecentVersion(long maxVersion)
     *
     * Parameter equivalence classes:
     * - Maximum below every stored version.
     * - Maximum equal to the oldest stored version.
     * - Maximum between two stored versions.
     * - Maximum equal to an intermediate stored version.
     * - Maximum equal to the newest stored version.
     * - Maximum greater than the newest stored version.
     *
     * Object-state equivalence class:
     * - Multiple completed positive versions.
     *
     * Boundary values:
     * - Immediately below and above stored versions.
     *
     * Expected:
     * - Returns the greatest stored version <= maxVersion.
     * - Returns null if no stored version qualifies.
     */
    @Test
    void testMostRecentVersionPositiveBoundariesAndGaps()
            throws IOException {

        createCompletedVersion(10L);
        createCompletedVersion(20L);
        createCompletedVersion(30L);

        // Below the oldest version.
        assertNull(store.mostRecentVersion(9L));

        // Exactly the oldest version.
        assertEquals(
                Long.valueOf(10L),
                store.mostRecentVersion(10L)
        );

        // Immediately above the oldest version.
        assertEquals(
                Long.valueOf(10L),
                store.mostRecentVersion(11L)
        );

        // Between two stored versions.
        assertEquals(
                Long.valueOf(10L),
                store.mostRecentVersion(19L)
        );

        // Exactly an intermediate version.
        assertEquals(
                Long.valueOf(20L),
                store.mostRecentVersion(20L)
        );

        // Immediately above an intermediate version.
        assertEquals(
                Long.valueOf(20L),
                store.mostRecentVersion(21L)
        );

        // Immediately below the newest version.
        assertEquals(
                Long.valueOf(20L),
                store.mostRecentVersion(29L)
        );

        // Exactly the newest version.
        assertEquals(
                Long.valueOf(30L),
                store.mostRecentVersion(30L)
        );

        // Above the newest version.
        assertEquals(
                Long.valueOf(30L),
                store.mostRecentVersion(31L)
        );

        assertEquals(
                Long.valueOf(30L),
                store.mostRecentVersion(Long.MAX_VALUE)
        );
    }

    /**
     * mostRecentVersion(long maxVersion)
     *
     * Parameter equivalence classes:
     * - Negative maximum.
     * - Zero maximum.
     * - Positive maximum.
     *
     * Object-state equivalence classes:
     * - Store containing negative versions.
     * - Store containing zero.
     * - Store containing positive versions.
     *
     * Boundary values:
     * - -11, -10, -9, -1, 0, 1, 4, 5.
     *
     * Expected:
     * - Negative and zero versions are handled numerically.
     * - The greatest qualifying version is returned.
     */
    @Test
    void testMostRecentVersionNegativeAndZeroBoundaries()
            throws IOException {

        createCompletedVersion(-10L);
        createCompletedVersion(-1L);
        createCompletedVersion(0L);
        createCompletedVersion(5L);

        assertNull(store.mostRecentVersion(-11L));

        assertEquals(
                Long.valueOf(-10L),
                store.mostRecentVersion(-10L)
        );

        assertEquals(
                Long.valueOf(-10L),
                store.mostRecentVersion(-9L)
        );

        assertEquals(
                Long.valueOf(-1L),
                store.mostRecentVersion(-1L)
        );

        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(0L)
        );

        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(1L)
        );

        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(4L)
        );

        assertEquals(
                Long.valueOf(5L),
                store.mostRecentVersion(5L)
        );
    }

    /**
     * mostRecentVersion(long maxVersion)
     *
     * Parameter equivalence classes:
     * - Long.MIN_VALUE.
     * - Long.MIN_VALUE + 1.
     * - Long.MAX_VALUE - 1.
     * - Long.MAX_VALUE.
     *
     * Object-state equivalence classes:
     * - Store containing extreme long values.
     * - Store containing malformed completed-version markers.
     *
     * Boundary and error cases:
     * - Selection at both ends of the long range.
     * - Propagation of IllegalArgumentException from getAllVersions().
     *
     * Expected:
     * - Extreme long values are compared correctly.
     * - Invalid stored versions cause an exception even when
     *   another valid version satisfies maxVersion.
     */
    @Test
    void testMostRecentVersionExtremeValuesAndInvalidStore()
            throws IOException {

        createCompletedVersion(Long.MIN_VALUE);
        createCompletedVersion(0L);
        createCompletedVersion(Long.MAX_VALUE);

        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(Long.MIN_VALUE)
        );

        assertEquals(
                Long.valueOf(Long.MIN_VALUE),
                store.mostRecentVersion(Long.MIN_VALUE + 1)
        );

        assertEquals(
                Long.valueOf(0L),
                store.mostRecentVersion(Long.MAX_VALUE - 1)
        );

        assertEquals(
                Long.valueOf(Long.MAX_VALUE),
                store.mostRecentVersion(Long.MAX_VALUE)
        );

        // Add an invalid completed-version marker.
        Files.createFile(tempDir.resolve("not-a-number"));
        Files.createFile(tempDir.resolve("not-a-number.version"));

        // mostRecentVersion() calls getAllVersions() before filtering.
        // Therefore, malformed completed versions must propagate
        // IllegalArgumentException regardless of maxVersion.
        assertThrows(
                IllegalArgumentException.class,
                () -> store.mostRecentVersion(Long.MIN_VALUE)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> store.mostRecentVersion(Long.MAX_VALUE)
        );
    }
}

// ###Test END##
