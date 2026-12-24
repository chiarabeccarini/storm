package org.apache.storm.hdfs.spout;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.storm.Config;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.utils.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.Invocation;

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
    private static final String DATA_FILE = "dati.txt";
    private static final String IN_PROGRESS_SUFFIX = ".inprogress";
    // La documentazione non dà misure (H14, H19): K chiamate per fase e un limite di tempo per caso,
    // con il margine per l'avvio di Mockito e di Hadoop, che paga il primo caso della JVM.
    private static final int CALLS = 20;
    private static final int TIMEOUT_SECONDS = 30;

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

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv1BaseEmitsLinesAndArchivesAfterAcks() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTupleUntil(spout, () -> !emissions(collector).isEmpty());
        assertFalse(emissions(collector).isEmpty());
        assertFalse(Files.exists(sourceFile(DATA_FILE)));
        assertTrue(Files.exists(sourceFile(DATA_FILE + IN_PROGRESS_SUFFIX)));
        assertTrue(Files.exists(lockFile(DATA_FILE)));

        List<Emission> emitted = callsEmittingBaseLines(spout, collector);
        for (Emission emission : emitted) {
            assertEquals(Utils.DEFAULT_STREAM_ID, emission.stream());
            assertNotNull(emission.messageId());
        }

        emitted.forEach(emission -> spout.ack(emission.messageId()));
        callNextTupleUntil(spout, () -> isArchived(DATA_FILE));
        assertArchived(DATA_FILE);
        assertEquals(2, emissions(collector).size());
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv2DefaultSuffixIgnoresOnlyNameEndingWithIt() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("dati.txt.ignore", "ignorata");
        writeSourceFile("dati.ignore.txt", "uno");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        List<Emission> emitted = callsLeavingIgnoredFile(spout, collector, "dati.txt.ignore");

        assertEquals(List.of(List.of("uno")), valuesOf(emitted));
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv3CustomSuffixAndOutputStream() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.tmp", "ignorata");
        writeSourceFile("b.ignore", "uno");
        HdfsSpout spout = baseSpout().setIgnoreSuffix(".tmp").withOutputStream("righe");
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        List<Emission> emitted = callsLeavingIgnoredFile(spout, collector, "a.tmp");

        assertEquals(List.of(List.of("uno")), valuesOf(emitted));
        assertEquals("righe", emitted.get(0).stream());
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv4ZeroMaxOutstandingEmitsNothing() throws IOException {
        assertPauseAtMaxOutstanding(0, List.of(), List.of());
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    @Disabled("Difetto: con gli acker e setMaxOutstanding(1) lo spout emette 3 tuple non confermate,"
            + " mentre la documentazione dice che il massimo \"Limits the number of unACKed tuples\"")
    void nv5MaxOutstandingOnePausesUntilAck() throws IOException {
        assertPauseAtMaxOutstanding(1, List.of(List.of("uno")), List.of(List.of("uno"), List.of("due")));
    }

    // Nel test di unità nessuno conferma le tuple: si controlla che senza acker lo spout non le aspetti (H13).
    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv6NoAckersIgnoresMaxOutstanding() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout().setMaxOutstanding(1);
        SpoutOutputCollector collector = openWithAckers(spout, 0);

        callNextTuple(spout, CALLS);

        assertEquals(List.of(List.of("uno"), List.of("due")), valuesOf(emissions(collector)));
        assertArchived(DATA_FILE);
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    @Disabled("Difetto: i valori della prima tupla cambiano dopo l'emissione (le due tuple contengono gli stessi"
            + " oggetti IntWritable e Text), mentre la documentazione di emit dice \"The emitted values must be"
            + " immutable\"")
    void nv7SequenceFileRecords() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceSequenceFile("dati.seq", "uno", "due");
        HdfsSpout spout = spoutWith("seq", LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE), pathOf(BAD_FILES),
                SequenceFileReader.defaultFields);
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTuple(spout, CALLS);

        assertEquals(List.of(List.of("1", "uno"), List.of("2", "due")), valuesOf(emissions(collector)));
    }

    // Il nome del file tra i file rovinati non si controlla: F1.h dice solo "moved to this location".
    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    @Disabled("Comportamento permissivo: il file di testo letto come sequenze resta .inprogress e non va tra i file"
            + " rovinati; che sia un \"error parsing a file's contents\" è un'ipotesi (H20 smentita)")
    void nv8TextFileWithSeqReaderGoesToBadFiles() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = spoutWith("seq", LOCAL_FS_URI, pathOf(SOURCE), pathOf(ARCHIVE), pathOf(BAD_FILES),
                SequenceFileReader.defaultFields);
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));

        assertTrue(emissions(collector).isEmpty());
        assertEquals(1, countEntries(dir(BAD_FILES)));
        assertFalse(Files.exists(sourceFile(DATA_FILE)));
        assertFalse(Files.exists(sourceFile(DATA_FILE + IN_PROGRESS_SUFFIX)));
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv9FileArrivingWithSuffixIsConsumedAfterRename() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTuple(spout, CALLS);
        assertTrue(emissions(collector).isEmpty());

        writeSourceFile("dati.txt.ignore", "uno", "due");
        callNextTuple(spout, CALLS);
        assertTrue(emissions(collector).isEmpty());

        Files.move(sourceFile("dati.txt.ignore"), sourceFile(DATA_FILE));
        callNextTuple(spout, CALLS);
        assertEquals(List.of(List.of("uno"), List.of("due")), valuesOf(emissions(collector)));
    }

    // L'ordine tra i due file non è documentato e non si controlla.
    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv10EmptyAndOneLineFilesAreArchived() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt");
        writeSourceFile("b.txt", "uno");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTuple(spout, CALLS);
        List<Emission> emitted = emissions(collector);
        assertEquals(List.of(List.of("uno")), valuesOf(emitted));

        spout.ack(emitted.get(0).messageId());
        callNextTupleUntil(spout, () -> isArchived("a.txt") && isArchived("b.txt"));
        assertArchived("a.txt");
        assertArchived("b.txt");
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv11FailedTupleIsReplayed() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);
        List<Emission> emitted = callsEmittingBaseLines(spout, collector);

        spout.fail(emitted.get(0).messageId());
        callNextTupleUntil(spout, () -> emissions(collector).size() > 2);

        List<Emission> afterFail = emissions(collector);
        assertTrue(afterFail.size() > 2);
        assertEquals(List.of("uno"), afterFail.get(2).values());
        assertEquals(Utils.DEFAULT_STREAM_ID, afterFail.get(2).stream());
    }

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv12PendingTupleKeepsFileInProgress() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);
        List<Emission> emitted = callsEmittingBaseLines(spout, collector);

        spout.ack(emitted.get(0).messageId());
        callNextTuple(spout, CALLS);

        assertTrue(Files.exists(sourceFile(DATA_FILE + IN_PROGRESS_SUFFIX)));
        assertTrue(Files.exists(lockFile(DATA_FILE)));
        assertEquals(0, countEntries(dir(ARCHIVE)));
    }

    // Il rifiuto può arrivare dal setter, da open o dalla prima nextTuple (H15).
    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    @Disabled("Comportamento permissivo: lo spout accetta setMaxOutstanding(-1);"
            + " la documentazione non dice come gestire un massimo negativo (H15 smentita)")
    void ne1NegativeMaxOutstanding() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");

        assertThrows(Exception.class, () -> {
            HdfsSpout spout = baseSpout().setMaxOutstanding(-1);
            openWithAckers(spout, 1);
            spout.nextTuple();
        });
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

    private SpoutOutputCollector openWithAckers(HdfsSpout spout, int ackerExecutors) {
        Map<String, Object> conf = new HashMap<>();
        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, ackerExecutors);
        SpoutOutputCollector collector = collectorWithPending(0);
        openSpout(spout, conf, contextWithTaskId(TASK_ID), collector);
        return collector;
    }

    // Ogni riga termina con "\n"; un file senza righe resta vuoto.
    private void writeSourceFile(String fileName, String... lines) throws IOException {
        String content = Arrays.stream(lines).map(line -> line + "\n").collect(Collectors.joining());
        Files.writeString(sourceFile(fileName), content);
    }

    private static void callNextTuple(HdfsSpout spout, int times) {
        for (int call = 0; call < times; call++) {
            spout.nextTuple();
        }
    }

    // Fase "fino a": si chiama nextTuple finché vale lo stato atteso, al massimo K volte;
    // se non vale ancora, lo dicono le asserzioni che seguono.
    private static void callNextTupleUntil(HdfsSpout spout, BooleanSupplier expectedState) {
        for (int call = 0; call < CALLS && !expectedState.getAsBoolean(); call++) {
            spout.nextTuple();
        }
    }

    // Prima fase di NV1, NV11 e NV12: K chiamate sulla base B', che emette le due righe in ordine.
    private static List<Emission> callsEmittingBaseLines(HdfsSpout spout, SpoutOutputCollector collector) {
        callNextTuple(spout, CALLS);
        List<Emission> emitted = emissions(collector);
        assertEquals(List.of(List.of("uno"), List.of("due")), valuesOf(emitted));
        return emitted;
    }

    // Suffisso, NV2 e NV3: K chiamate; il file con il suffisso resta nella sorgente con il suo nome, senza lock.
    private List<Emission> callsLeavingIgnoredFile(HdfsSpout spout, SpoutOutputCollector collector,
            String ignoredFile) {
        callNextTuple(spout, CALLS);
        assertTrue(Files.exists(sourceFile(ignoredFile)));
        assertFalse(Files.exists(lockFile(ignoredFile)));
        return emissions(collector);
    }

    // Massimo, NV4 e NV5: K chiamate, conferma di tutte le tuple emesse, altre K chiamate.
    private void assertPauseAtMaxOutstanding(int maxOutstanding, List<List<String>> afterFirstCalls,
            List<List<String>> afterAckAndMoreCalls) throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due", "tre");
        HdfsSpout spout = baseSpout().setMaxOutstanding(maxOutstanding);
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTuple(spout, CALLS);
        List<Emission> emitted = emissions(collector);
        assertEquals(afterFirstCalls, valuesOf(emitted));

        emitted.forEach(emission -> spout.ack(emission.messageId()));
        callNextTuple(spout, CALLS);
        assertEquals(afterAckAndMoreCalls, valuesOf(emissions(collector)));
    }

    // Sul file system locale di Hadoop il writer scrive accanto al file anche un checksum (.crc): si scrive
    // fuori dalla sorgente e si sposta il solo file, come suggerisce il README (F1.m). Chiavi 1, 2, ...
    private void writeSourceSequenceFile(String fileName, String... values) throws IOException {
        createDirectories("seq");
        Path written = dir("seq").resolve(fileName);
        try (SequenceFile.Writer writer = SequenceFile.createWriter(new Configuration(),
                SequenceFile.Writer.file(new org.apache.hadoop.fs.Path(written.toUri())),
                SequenceFile.Writer.keyClass(IntWritable.class),
                SequenceFile.Writer.valueClass(Text.class))) {
            for (int index = 0; index < values.length; index++) {
                writer.append(new IntWritable(index + 1), new Text(values[index]));
            }
        }
        Files.move(written, sourceFile(fileName));
    }

    private static long countEntries(Path directory) throws IOException {
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.count();
        }
    }

    private Path sourceFile(String fileName) {
        return dir(SOURCE).resolve(fileName);
    }

    // Cartella dei lock predefinita (F1.h) e lock con lo stesso nome del file (F1.n).
    private Path lockFile(String fileName) {
        return dir(SOURCE).resolve(".lock").resolve(fileName);
    }

    private boolean isArchived(String fileName) {
        return Files.exists(dir(ARCHIVE).resolve(fileName))
                && !Files.exists(sourceFile(fileName + IN_PROGRESS_SUFFIX))
                && !Files.exists(lockFile(fileName));
    }

    private void assertArchived(String fileName) {
        assertTrue(Files.exists(dir(ARCHIVE).resolve(fileName)));
        assertFalse(Files.exists(sourceFile(fileName + IN_PROGRESS_SUFFIX)));
        assertFalse(Files.exists(lockFile(fileName)));
    }

    // Quale variante di emit usi lo spout non è documentato (F10.b, F10.d): si leggono tutte,
    // nell'ordine in cui sono arrivate al mock. Si leggono dopo le chiamate: i valori emessi
    // "must be immutable" (F10.b, in tutte le varianti).
    private static List<Emission> emissions(SpoutOutputCollector collector) {
        return mockingDetails(collector).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("emit"))
                .sorted(Comparator.comparingInt(Invocation::getSequenceNumber))
                .map(HdfsSpoutBBTest::toEmission)
                .toList();
    }

    // Lo stream c'è se il primo parametro è una String, altrimenti è quello predefinito (F14.c);
    // il message id c'è se segue la tupla. La forma dei valori non è documentata (H11): si confronta quella testuale.
    private static Emission toEmission(Invocation emit) {
        Object[] arguments = emit.getArguments();
        boolean withStream = emit.getMethod().getParameterTypes()[0] == String.class;
        int tupleIndex = withStream ? 1 : 0;
        String stream = withStream ? (String) arguments[0] : Utils.DEFAULT_STREAM_ID;
        Object messageId = arguments.length > tupleIndex + 1 ? arguments[tupleIndex + 1] : null;
        List<String> values = ((List<?>) arguments[tupleIndex]).stream().map(String::valueOf).toList();
        return new Emission(stream, values, messageId);
    }

    private static List<List<String>> valuesOf(List<Emission> emitted) {
        return emitted.stream().map(Emission::values).toList();
    }

    private record Emission(String stream, List<String> values, Object messageId) {
    }
}
