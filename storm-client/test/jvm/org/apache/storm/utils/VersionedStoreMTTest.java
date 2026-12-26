package org.apache.storm.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Test aggiunti dopo la prima esecuzione di PIT sui test black-box e control-flow: ognuno uccide almeno un
// mutante che quelli lasciano vivo. Gli oracoli vengono da ipotesi scritte prima di eseguire.
class VersionedStoreMTTest {

    private static final long VERSION = 3;

    @TempDir
    Path workDir;

    private VersionedStore store;

    @BeforeEach
    void createStore() throws IOException {
        store = new VersionedStore(workDir.toString(), false);
    }

    // deleteVersion, segno di conferma: se restasse, la versione ricreata risulterebbe già confermata.
    @Test
    void mt1DeletedVersionCreatedAgainIsNotConfirmed() throws IOException {
        store.succeedVersion(createVersionWithContent());
        store.deleteVersion(VERSION);

        createVersionWithContent();

        assertEquals(List.of(), store.getAllVersions());
    }

    // failVersion e deleteVersion, contenuto: la lista non lo mostra, perché la versione non è confermata.
    @Test
    void mt2FailedVersionLeavesNoContent() throws IOException {
        String versionPath = createVersionWithContent();

        store.failVersion(versionPath);

        assertFalse(Files.exists(Path.of(versionPath)));
    }

    private String createVersionWithContent() throws IOException {
        String versionPath = store.createVersion(VERSION);
        Files.createDirectories(Path.of(versionPath));
        return versionPath;
    }
}
