package org.apache.storm.utils;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Test aggiunti dopo la misura di copertura dei soli test black-box: ognuno chiude un ramo che quelli
// non raggiungono. Gli oracoli vengono dalla documentazione o da ipotesi scritte prima di eseguire.
class VersionedStoreCFTest {

    @TempDir
    Path workDir;

    // createVersion, numero già confermato.
    @Test
    void cf1ExistingVersionIsNotCreatedAgain() throws IOException {
        VersionedStore store = storeWithSucceededVersions(5);

        assertThrows(Exception.class, () -> store.createVersion(5));

        assertEquals(List.of(5L), store.getAllVersions());
    }

    // getAllVersions, versione confermata senza più il suo contenuto.
    @Test
    void cf2VersionWithoutContentIsNotListed() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2, 5);

        Files.delete(Path.of(store.versionPath(5)));

        assertEquals(List.of(2L), store.getAllVersions());
    }

    // deleteVersion, chiamato da failVersion: nessun contenuto da cancellare.
    @Test
    void cf3VersionFailedBeforeWritingItsContent() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2);
        String versionPath = store.createVersion(5);

        assertDoesNotThrow(() -> store.failVersion(versionPath));

        assertEquals(List.of(2L), store.getAllVersions());
    }

    // validateAndGetVersion e parseVersion, nome che non è un numero.
    @Test
    void cf4PathThatIsNotAVersionIsRefused() throws IOException {
        VersionedStore store = storeWithSucceededVersions(2);
        String notAVersion = Files.createDirectory(workDir.resolve("bozza")).toString();

        assertThrows(Exception.class, () -> store.succeedVersion(notAVersion));

        assertEquals(List.of(2L), store.getAllVersions());
    }

    // Il contenuto di una versione lo scrive chi usa lo store, nel percorso restituito da createVersion.
    private VersionedStore storeWithSucceededVersions(long... versions) throws IOException {
        VersionedStore store = new VersionedStore(workDir.toString(), false);
        for (long version : versions) {
            String versionPath = store.createVersion(version);
            Files.createDirectory(Path.of(versionPath));
            store.succeedVersion(versionPath);
        }
        return store;
    }
}
