package org.apache.storm.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VersionedStoreBBTest {

    private static final String MISSING_DIR = "store";
    private static final long MAX_ABOVE_ALL = 6;

    @TempDir
    Path workDir;

    @Test
    void gv1BaseStoreWithoutVersions() throws IOException {
        VersionedStore store = baseStore();

        assertEquals(List.of(), store.getAllVersions());
    }

    @Test
    void gv2OneSucceededVersion() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5);

        assertEquals(List.of(5L), store.getAllVersions());
    }

    @Test
    void gv3VersionsCreatedInAscendingOrder() throws IOException {
        VersionedStore store = storeWithSucceededVersions(1, 2);

        assertEquals(List.of(2L, 1L), store.getAllVersions());
    }

    // Ordine di creazione misto: con la lettura (a2) la lista sarebbe [1, 3, 2].
    @Test
    void gv4VersionsCreatedInMixedOrderAreSortedByNumber() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 3, 1);

        assertEquals(List.of(3L, 2L, 1L), store.getAllVersions());
    }

    @Test
    void gv5FailedAndDeletedVersionsAreNotListed() throws IOException {
        VersionedStore store = baseStore();
        addSucceededVersion(store, 1);
        addFailedVersion(store, 2);
        addDeletedVersion(store, 3);
        addSucceededVersion(store, 5);

        assertEquals(List.of(5L, 1L), store.getAllVersions());
    }

    @Test
    void gv6UnconfirmedVersionIsNotListed() throws IOException {
        VersionedStore store = storeWithSucceededVersions(1);
        addUnconfirmedVersion(store, 2);

        assertEquals(List.of(1L), store.getAllVersions());
    }

    @Test
    void gv7MissingDirIsCreatedByConstructor() throws IOException {
        Path storeDir = workDir.resolve(MISSING_DIR);

        VersionedStore store = new VersionedStore(storeDir.toString(), true);

        assertTrue(Files.isDirectory(storeDir));
        assertEquals(List.of(), store.getAllVersions());
    }

    // Non è scritto se l'eccezione arrivi dal costruttore o dal metodo: il caso li comprende entrambi (H7).
    @Test
    @Disabled("Comportamento permissivo: la cartella mancante e non creata è accettata e la lista è vuota;"
            + " la documentazione non dice come gestirla (H7 smentita)")
    void ge1MissingDirNotCreated() {
        String storeDir = workDir.resolve(MISSING_DIR).toString();

        assertThrows(IOException.class, () -> new VersionedStore(storeDir, false).getAllVersions());
    }

    @Test
    void mv1MaxAboveAllVersions() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 5);

        assertEquals(5L, store.mostRecentVersion(MAX_ABOVE_ALL));
    }

    // Con la lettura (d2), solo le versioni strettamente sotto il massimo, il risultato sarebbe 2.
    @Test
    void mv2MaxEqualToVersionIsIncluded() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 5);

        assertEquals(5L, store.mostRecentVersion(5));
    }

    @Test
    void mv3MaxBetweenTwoVersions() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 5);

        assertEquals(2L, store.mostRecentVersion(4));
    }

    @Test
    void mv4MaxBelowAllVersions() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 5);

        assertNull(store.mostRecentVersion(1));
    }

    @Test
    void mv5StoreWithoutVersions() throws IOException {
        VersionedStore store = baseStore();

        assertNull(store.mostRecentVersion(MAX_ABOVE_ALL));
    }

    // Con la lettura (a2), la più recente è l'ultima creata, il risultato sarebbe 2.
    @Test
    void mv6VersionsCreatedInDescendingOrder() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5, 2);

        assertEquals(5L, store.mostRecentVersion(MAX_ABOVE_ALL));
    }

    @Test
    void mv7FailedAndDeletedVersionsAreNotConsidered() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2);
        addFailedVersion(store, 3);
        addDeletedVersion(store, 5);

        assertEquals(2L, store.mostRecentVersion(MAX_ABOVE_ALL));
    }

    @Test
    void mv8UnconfirmedVersionIsNotConsidered() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2);
        addUnconfirmedVersion(store, 5);

        assertEquals(2L, store.mostRecentVersion(MAX_ABOVE_ALL));
    }

    // Come in GE1, il caso comprende il costruttore e il metodo (H14).
    @Test
    @Disabled("Comportamento permissivo: la cartella mancante e non creata è accettata e il risultato è null;"
            + " la documentazione non dice come gestirla (H14 smentita)")
    void me1MissingDirNotCreated() {
        String storeDir = workDir.resolve(MISSING_DIR).toString();

        assertThrows(IOException.class, () -> new VersionedStore(storeDir, false).mostRecentVersion(MAX_ABOVE_ALL));
    }

    // La cartella temporanea esiste già: l'opzione di crearla non ha un effetto documentato (F1.b).
    private VersionedStore baseStore() throws IOException {
        return new VersionedStore(workDir.toString(), false);
    }

    private VersionedStore storeWithSucceededVersions(long... versions) throws IOException {
        VersionedStore store = baseStore();
        for (long version : versions) {
            addSucceededVersion(store, version);
        }
        return store;
    }

    // Preparazioni con chiamate reali: il contenuto della versione lo scrive chi usa lo store, nel percorso
    // restituito da createVersion (H15), che poi si ripassa così com'è (H3).
    private static String createVersionWithContent(VersionedStore store, long version) throws IOException {
        String versionPath = store.createVersion(version);
        Files.createDirectory(Path.of(versionPath));
        return versionPath;
    }

    private static void addSucceededVersion(VersionedStore store, long version) throws IOException {
        store.succeedVersion(createVersionWithContent(store, version));
    }

    private static void addFailedVersion(VersionedStore store, long version) throws IOException {
        store.failVersion(createVersionWithContent(store, version));
    }

    private static void addDeletedVersion(VersionedStore store, long version) throws IOException {
        addSucceededVersion(store, version);
        store.deleteVersion(version);
    }

    private static void addUnconfirmedVersion(VersionedStore store, long version) throws IOException {
        createVersionWithContent(store, version);
    }
}
