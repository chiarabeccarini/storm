package org.apache.storm.utils.evosuite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.storm.utils.VersionedStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Test generati da EvoSuite 1.2.0 su Storm 2.5.0, scelti e riscritti in JUnit 5. Il numero nel nome è quello del
// test originale, in docs/evosuite-raw. Una cartella temporanea prende il posto del file system simulato di EvoSuite.
class VersionedStoreEvoSuiteTest {

    private static final String STORE = "0";
    private static final String VERSION = "0";
    private static final long VERSION_NUMBER = 0;

    @TempDir
    Path workDir;

    @Test
    void evo00CleanupKeepingNoVersionOnMissingDir() throws IOException {
        VersionedStore store = storeWithoutDir("W");

        store.cleanup(0);

        assertEquals(pathOf("W"), store.getRoot());
    }

    @Test
    void evo02MissingVersionIsFailed() throws IOException {
        VersionedStore store = storeWithoutDir(STORE);

        store.failVersion(VERSION);

        assertEquals(pathOf(STORE), store.getRoot());
    }

    @Test
    void evo05PathWithoutNumberIsNotConfirmed() throws IOException {
        VersionedStore store = new VersionedStore(pathOf(".version"), true);

        assertThrows(RuntimeException.class, () -> store.succeedVersion(".version"));
    }

    @Test
    void evo26ConfirmedVersionIsListed() throws IOException {
        assertFalse(storeWithVersionDir().getAllVersions().isEmpty());
    }

    @Test
    void evo29MostRecentVersionEqualToMax() throws IOException {
        assertEquals(VERSION_NUMBER, storeWithVersionDir().mostRecentVersion(VERSION_NUMBER));
    }

    @Test
    void evo30MostRecentVersion() throws IOException {
        assertEquals(VERSION_NUMBER, storeWithVersionDir().mostRecentVersion());
    }

    @Test
    void evo31NoMostRecentVersionOnMissingDir() throws IOException {
        assertNull(storeWithoutDir(STORE).mostRecentVersion());
    }

    @Test
    void evo33NoMostRecentPathUpToMaxOnMissingDir() throws IOException {
        assertNull(storeWithoutDir(STORE).mostRecentVersionPath(0));
    }

    @Test
    void evo34VersionConfirmedWithoutContentHasNoPath() throws IOException {
        VersionedStore store = new VersionedStore(pathOf("-)Zkt5y!fb(D]~kb\"r"), true);

        store.succeedVersion(VERSION);

        assertNull(store.mostRecentVersionPath());
    }

    @Test
    void evo35CleanupWithNegativeNumberOfVersions() throws IOException {
        VersionedStore store = storeWithVersionFile();

        store.cleanup(-2020);

        assertEquals(pathOf(STORE), store.getRoot());
    }

    @Test
    void evo39MissingVersionIsDeleted() throws IOException {
        VersionedStore store = new VersionedStore(pathOf(STORE), true);

        store.deleteVersion(-1);

        assertEquals(pathOf(STORE), store.getRoot());
    }

    @Test
    void evo40ExistingVersionIsNotCreatedAgain() throws IOException {
        VersionedStore store = storeWithVersionFile();

        assertThrows(RuntimeException.class, () -> store.createVersion(VERSION_NUMBER));
    }

    @Test
    void evo43NoVersionUpToNegativeMax() throws IOException {
        assertNull(storeWithVersionDir().mostRecentVersion(-3773));
    }

    @Test
    void evo50CleanupOfEmptyStore() throws IOException {
        VersionedStore store = new VersionedStore(pathOf(".version"), true);

        store.cleanup();

        assertEquals(pathOf(".version"), store.getRoot());
    }

    private String pathOf(String name) {
        return workDir.resolve(name).toString();
    }

    private VersionedStore storeWithoutDir(String name) throws IOException {
        return new VersionedStore(pathOf(name), false);
    }

    private VersionedStore storeWithVersionDir() throws IOException {
        Files.createDirectories(workDir.resolve(STORE).resolve(VERSION));
        return confirmedStore();
    }

    private VersionedStore storeWithVersionFile() throws IOException {
        Files.createDirectories(workDir.resolve(STORE));
        Files.writeString(workDir.resolve(STORE).resolve(VERSION), "0\n");
        return confirmedStore();
    }

    private VersionedStore confirmedStore() throws IOException {
        VersionedStore store = new VersionedStore(pathOf(STORE), true);
        store.succeedVersion(VERSION);
        return store;
    }
}
