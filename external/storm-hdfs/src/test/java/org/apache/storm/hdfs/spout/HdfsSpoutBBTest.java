package org.apache.storm.hdfs.spout;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HdfsSpoutBBTest {

    private static final String COMPONENT_ID = "hdfs-spout";
    private static final int TASK_ID = 1;
    private static final String TEXT_READER = "text";
    private static final String LOCAL_FS_URI = "file:///";
    private static final String OUTPUT_FIELD = "riga";
    private static final String SOURCE = "in";
    private static final String ARCHIVE = "done";
    private static final String BAD_FILES = "bad";
    private static final String LOCKS = "locks";
    private static final String ARCHIVE_DIR_KEY = "hdfsspout.archive.dir";
    private static final String COMMIT_FREQUENCY_SEC_KEY = "hdfsspout.commit.sec";

    @TempDir
    Path workDir;

    private HdfsSpout openedSpout;

    // Si chiude solo uno spout che open ha aperto: i casi d'errore verificano open, non close.
    @AfterEach
    void closeOpenedSpout() {
        if (openedSpout != null) {
            openedSpout.close();
        }
    }

    @Test
    void v1BaseConfiguration() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = collectorWithPending(0);

        assertDoesNotThrow(() -> openSpout(spout, new HashMap<>(), contextWithTaskId(TASK_ID), collector));

        Path defaultLockDir = dir(SOURCE).resolve(".lock");
        assertSame(collector, spout.getCollector());
        assertEquals(pathPart(defaultLockDir), pathPart(spout.getLockDirPath()));
        assertTrue(Files.isDirectory(defaultLockDir));
        assertTrue(Files.isDirectory(dir(ARCHIVE)));
        assertTrue(Files.isDirectory(dir(BAD_FILES)));
    }

    @Test
    void v2SeqReaderCreatesMissingArchiveAndBadFilesDirs() throws IOException {
        createDirectories(SOURCE, LOCKS);
        HdfsSpout spout = spoutWith("seq", LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE), pathOf(BAD_FILES),
                OUTPUT_FIELD)
                .setLockDir(pathOf(LOCKS))
                .setCommitFrequencySec(1);

        assertDoesNotThrow(() -> openSpout(spout, new HashMap<>(), contextWithTaskId(TASK_ID),
                collectorWithPending(0)));

        assertTrue(Files.isDirectory(dir(ARCHIVE)));
        assertTrue(Files.isDirectory(dir(BAD_FILES)));
        assertEquals(pathPart(dir(LOCKS)), pathPart(spout.getLockDirPath()));
    }

    @Test
    void v3ReaderClassNameAndArchiveDirFromConfKey() throws IOException {
        createDirectories(SOURCE, BAD_FILES);
        String archiveFromKey = pathOf("doneK");
        HdfsSpout spout = new HdfsSpout()
                .setReaderType(TextFileReader.class.getName())
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(pathOf(SOURCE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .setLockDir(pathOf(LOCKS))
                .withOutputFields(OUTPUT_FIELD);
        Map<String, Object> conf = new HashMap<>();
        conf.put(ARCHIVE_DIR_KEY, archiveFromKey);

        assertDoesNotThrow(() -> openSpout(spout, conf, contextWithTaskId(TASK_ID), collectorWithPending(0)));

        assertTrue(Files.isDirectory(Path.of(archiveFromKey)));
        assertTrue(Files.isDirectory(dir(LOCKS)));
        assertEquals(pathPart(dir(LOCKS)), pathPart(spout.getLockDirPath()));
    }

    @Test
    void v4ContextWithTaskIdOutsideComponentTasks() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = collectorWithPending(0);

        assertDoesNotThrow(() -> openSpout(spout, new HashMap<>(), contextWithTaskId(2), collector));

        assertSame(collector, spout.getCollector());
        assertEquals(pathPart(dir(SOURCE).resolve(".lock")), pathPart(spout.getLockDirPath()));
    }

    @Test
    void v5CollectorWithPendingTuples() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = collectorWithPending(1);

        assertDoesNotThrow(() -> openSpout(spout, new HashMap<>(), contextWithTaskId(TASK_ID), collector));

        assertSame(collector, spout.getCollector());
    }

    @Test
    void e1NullConf() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();

        assertThrows(Exception.class, () -> openSpout(spout, null, contextWithTaskId(TASK_ID), collectorWithPending(0)));
    }

    @Test
    void e2NullContext() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();

        assertThrows(Exception.class, () -> openSpout(spout, new HashMap<>(), null, collectorWithPending(0)));
    }

    @Test
    @Disabled("Comportamento permissivo: open accetta un collector null;"
            + " la documentazione non dice come gestirlo (H1 smentita)")
    void e3NullCollector() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();

        assertThrows(Exception.class, () -> openSpout(spout, new HashMap<>(), contextWithTaskId(TASK_ID), null));
    }

    @Test
    void e4NullReaderType() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(null, LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE),
                pathOf(BAD_FILES), OUTPUT_FIELD));
    }

    @Test
    @Disabled("Comportamento permissivo: open accetta \"TEXT\", diverso da 'text' solo per le maiuscole;"
            + " la documentazione non dice come trattarlo (H5 smentita)")
    void e5UnsupportedReaderType() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith("TEXT", LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE),
                pathOf(BAD_FILES), OUTPUT_FIELD));
    }

    @Test
    @Disabled("Comportamento permissivo: open accetta l'URI \"\";"
            + " che \"\" valga come URI non impostato è un'ipotesi (H10), e la reazione attesa anche (H5)")
    void e6EmptyHdfsUri() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(TEXT_READER, "", pathOf(SOURCE), pathOf(ARCHIVE),
                pathOf(BAD_FILES), OUTPUT_FIELD));
    }

    @Test
    void e7UriWithoutFileSystem() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(TEXT_READER, "nofs://localhost:8020", pathOf(SOURCE),
                pathOf(ARCHIVE), pathOf(BAD_FILES), OUTPUT_FIELD));
    }

    @Test
    void e8SourceDirNotSet() throws IOException {
        assertSettingAndOpenFail(() -> new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setHdfsUri(LOCAL_FS_URI)
                .setArchiveDir(pathOf(ARCHIVE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .withOutputFields(OUTPUT_FIELD));
    }

    // I lock predefiniti stanno dentro la sorgente (F1.h) e la loro cartella si crea (H6):
    // con i lock fuori dalla sorgente l'esito dipende solo dalla sorgente inesistente.
    @Test
    @Disabled("Comportamento permissivo: open accetta una sorgente inesistente;"
            + " la documentazione non dice che debba già esistere (H5 smentita)")
    void e9MissingSourceDir() throws IOException {
        createDirectories(ARCHIVE, BAD_FILES, LOCKS);
        HdfsSpout spout = baseSpout().setLockDir(pathOf(LOCKS));

        assertThrows(Exception.class, () -> openSpout(spout, new HashMap<>(), contextWithTaskId(TASK_ID),
                collectorWithPending(0)));
    }

    @Test
    void e10NullArchiveDir() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(TEXT_READER, LOCAL_FS_URI, pathOf(SOURCE), null,
                pathOf(BAD_FILES), OUTPUT_FIELD));
    }

    @Test
    void e11EmptyBadFilesDir() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(TEXT_READER, LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE), "",
                OUTPUT_FIELD));
    }

    // Il valore cambiato sta nella conf: l'eccezione deve arrivare da open, non dai setter.
    @Test
    void e12ZeroCommitFrequencyInConf() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        Map<String, Object> conf = new HashMap<>();
        conf.put(COMMIT_FREQUENCY_SEC_KEY, 0);

        assertThrows(Exception.class, () -> openSpout(spout, conf, contextWithTaskId(TASK_ID), collectorWithPending(0)));
    }

    @Test
    @Disabled("Difetto: open accetta setCommitFrequencySec(-1),"
            + " mentre la documentazione chiede un valore \"greater than 0\"")
    void e13NegativeCommitFrequency() throws IOException {
        assertSettingAndOpenFail(() -> baseSpout().setCommitFrequencySec(-1));
    }

    @Test
    @Disabled("Comportamento permissivo: open accetta withOutputFields() senza campi; che l'array vuoto"
            + " valga come campi non impostati è un'ipotesi (H10), e la reazione attesa anche (H5)")
    void e14NoOutputFields() throws IOException {
        assertSettingAndOpenFail(() -> spoutWith(TEXT_READER, LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE),
                pathOf(BAD_FILES)));
    }

    // Casi d'errore con il valore cambiato in un setter: cartelle della base B,
    // poi un'eccezione attesa da "setter + open", di tipo non documentato (H5).
    private void assertSettingAndOpenFail(Supplier<HdfsSpout> configuredSpout) throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        assertThrows(Exception.class, () -> openSpout(configuredSpout.get(), new HashMap<>(),
                contextWithTaskId(TASK_ID), collectorWithPending(0)));
    }

    private HdfsSpout baseSpout() {
        return spoutWith(TEXT_READER, LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE), pathOf(BAD_FILES),
                OUTPUT_FIELD);
    }

    // Ogni setter si chiama una sola volta: che conti l'ultimo valore dato non è documentato.
    private static HdfsSpout spoutWith(String readerType, String hdfsUri, String sourceDir, String archiveDir,
            String badFilesDir, String... outputFields) {
        return new HdfsSpout()
                .setReaderType(readerType)
                .setHdfsUri(hdfsUri)
                .setSourceDir(sourceDir)
                .setArchiveDir(archiveDir)
                .setBadFilesDir(badFilesDir)
                .withOutputFields(outputFields);
    }

    private void openSpout(HdfsSpout spout, Map<String, Object> conf, TopologyContext context,
            SpoutOutputCollector collector) {
        spout.open(conf, context, collector);
        openedSpout = spout;
    }

    private void createDirectories(String... names) throws IOException {
        for (String name : names) {
            Files.createDirectory(dir(name));
        }
    }

    private Path dir(String name) {
        return workDir.resolve(name);
    }

    private String pathOf(String name) {
        return dir(name).toString();
    }

    // Mock non rigorosi: in black-box non si sa quali di questi metodi usi open,
    // quindi uno stub mai chiamato non deve far fallire il test.
    private static TopologyContext contextWithTaskId(int taskId) {
        TopologyContext context = mock(TopologyContext.class);
        when(context.getThisTaskId()).thenReturn(taskId);
        when(context.getThisComponentId()).thenReturn(COMPONENT_ID);
        when(context.getComponentTasks(COMPONENT_ID)).thenReturn(List.of(TASK_ID));
        when(context.getThisTaskIndex()).thenReturn(0);
        return context;
    }

    private static SpoutOutputCollector collectorWithPending(long pendingCount) {
        SpoutOutputCollector collector = mock(SpoutOutputCollector.class);
        when(collector.getPendingCount()).thenReturn(pendingCount);
        return collector;
    }

    private static String pathPart(Path localPath) {
        return pathPart(new org.apache.hadoop.fs.Path(localPath.toString()));
    }

    // La forma esatta del Path restituito (con o senza schema) non è documentata:
    // si confronta solo la parte di percorso.
    private static String pathPart(org.apache.hadoop.fs.Path hadoopPath) {
        return org.apache.hadoop.fs.Path.getPathWithoutSchemeAndAuthority(hadoopPath).toString();
    }
}
