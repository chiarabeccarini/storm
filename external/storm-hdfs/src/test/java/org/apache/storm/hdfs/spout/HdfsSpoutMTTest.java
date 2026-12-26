package org.apache.storm.hdfs.spout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.fs.FileSystem;
import org.apache.storm.Config;
import org.apache.storm.hdfs.spout.HdfsSpoutCFTest.FaultyTextReader;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.Invocation;

// Test aggiunti dopo la prima esecuzione di PIT sui test black-box e control-flow: ognuno uccide almeno un
// mutante che quelli lasciano vivo, tranne i due disabilitati, che documentano difetti trovati studiando i
// mutanti. Gli oracoli vengono dalla documentazione o da ipotesi scritte prima di eseguire.
@Timeout(value = HdfsSpoutMTTest.TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
class HdfsSpoutMTTest {

    // Con il margine per l'avvio di Hadoop e di Mockito, che paga il primo caso della JVM.
    static final int TIMEOUT_SECONDS = 60;
    private static final int CALLS = 20;
    private static final int COMMIT_SECONDS = 3;
    private static final long WAIT_MILLIS = (COMMIT_SECONDS + 1) * 1000L;
    // Ogni nota di avanzamento contiene l'id del componente: così lungo, la nota arriva subito sul disco.
    private static final String COMPONENT_ID = "hdfs-spout".repeat(500);
    private static final int TASK_ID = 1;
    private static final String TEXT_READER = "text";
    private static final String LOCAL_FS_URI = "file:///";
    private static final String OUTPUT_FIELD = "riga";
    private static final String SOURCE = "in";
    private static final String ARCHIVE = "done";
    private static final String BAD_FILES = "bad";
    private static final String DATA_FILE = "dati.txt";
    private static final String IN_PROGRESS_SUFFIX = ".inprogress";

    @TempDir
    Path workDir;

    private HdfsSpout openedSpout;

    @AfterEach
    void closeSpoutAndFileSystem() throws IOException {
        if (openedSpout != null) {
            openedSpout.close();
        }
        FileSystem.closeAll();
    }

    // nextTuple senza acker e canCommitNow: il primo record crea il lock, poi una nota ogni 2 record.
    @Test
    void mt1ProgressIsRecordedEveryTwoRecords() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due", "tre", "quattro", "cinque");
        HdfsSpout spout = baseSpout().setCommitFrequencyCount(2);
        open(spout, confWithAckers(0));

        callNextTuple(spout, 1);

        assertTrue(nextTupleRecordsProgress(spout));
        assertFalse(nextTupleRecordsProgress(spout));
        assertTrue(nextTupleRecordsProgress(spout));
    }

    // commitProgress e setupCommitElapseTimer: con il solo criterio del tempo, una nota ogni 3 secondi.
    @Test
    void mt2ProgressIsRecordedOnceEveryPeriod() throws IOException, InterruptedException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due", "tre", "quattro", "cinque");
        HdfsSpout spout = baseSpout().setCommitFrequencyCount(0).setCommitFrequencySec(COMMIT_SECONDS);
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        callNextTuple(spout, 1);
        long lockSizeAtStart = lockSize();
        spout.ack(emissions(collector).get(0).messageId());
        callNextTuple(spout, 1);
        assertEquals(lockSizeAtStart, lockSize());

        Thread.sleep(WAIT_MILLIS);
        assertTrue(nextTupleRecordsProgress(spout));
        assertFalse(nextTupleRecordsProgress(spout));

        Thread.sleep(WAIT_MILLIS);
        assertTrue(nextTupleRecordsProgress(spout));
    }

    // closeReaderAndResetTrackers, tuple in attesa: "uno" non è mai confermata, ma il suo file è già scartato.
    @Test
    void mt3PendingTupleOfABadFileDoesNotHoldTheNextFile() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt", "uno", FaultyTextReader.PARSE_ERROR);
        HdfsSpout spout = spoutWith(FaultyTextReader.class.getName());
        SpoutOutputCollector collector = open(spout, confWithAckers(1));
        callNextTuple(spout, CALLS);

        writeSourceFile("b.txt", "due");
        callNextTuple(spout, CALLS);
        spout.ack(emissions(collector).get(1).messageId());

        assertArchived("b.txt");
    }

    // closeReaderAndResetTrackers, posizioni confermate: quelle di a.txt non contano nel massimo di b.txt.
    @Test
    void mt4AckedTuplesOfAFinishedFileDoNotCountInTheLimit() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt", "uno", "due");
        HdfsSpout spout = baseSpout().setMaxOutstanding(2);
        SpoutOutputCollector collector = open(spout, confWithAckers(1));
        callNextTuple(spout, CALLS);
        emissions(collector).forEach(emission -> spout.ack(emission.messageId()));
        callNextTuple(spout, CALLS);
        assertArchived("a.txt");

        writeSourceFile("b.txt", "tre", "quattro");
        callNextTuple(spout, 1);
        spout.ack(emissions(collector).get(2).messageId());
        callNextTuple(spout, 1);

        assertEquals(List.of("uno", "due", "tre", "quattro"), emittedLines(collector));
    }

    // closeReaderAndResetTrackers, lettore.
    @Test
    void mt5ReaderOfAFinishedFileIsClosed() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno");
        ClosingTextReader.closed = false;
        HdfsSpout spout = spoutWith(ClosingTextReader.class.getName());
        open(spout, confWithAckers(0));

        callNextTuple(spout, CALLS);

        assertArchived(DATA_FILE);
        assertTrue(ClosingTextReader.closed);
    }

    // open, impostazioni del client HDFS: umask 077, cioè cartelle nuove accessibili solo al proprietario.
    @Test
    void mt6HdfsClientSettingsApplyToCreatedDirectories() throws IOException {
        createDirectories(SOURCE, BAD_FILES);
        Map<String, Object> conf = confWithAckers(1);
        conf.put("hdfs.config", Map.of("fs.permissions.umask-mode", "077"));
        // Hadoop riusa il file system già aperto da altri test, con le loro impostazioni.
        FileSystem.closeAll();

        open(baseSpout(), conf);

        assertEquals(PosixFilePermissions.fromString("rwx------"), Files.getPosixFilePermissions(dir(ARCHIVE)));
    }

    @Test
    @Disabled("Difetto: se una tupla fallisce e subito dopo si conferma l'ultima in attesa, il file va nell'archivio"
            + " e la tupla fallita non si ripete, mentre la documentazione dice \"After a file is processed completely"
            + " it will be moved\" e, di fail, \"put that message back on the queue to be replayed at a later time\"")
    void mt7FailedTupleIsReplayedBeforeArchiving() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = open(spout, confWithAckers(1));
        callNextTuple(spout, CALLS);

        spout.fail(emissions(collector).get(0).messageId());
        spout.ack(emissions(collector).get(1).messageId());
        callNextTuple(spout, CALLS);

        assertEquals(List.of("uno", "due", "uno"), emittedLines(collector));
    }

    @Test
    @Disabled("Difetto: se le tuple di un file sono tutte confermate prima che lo spout ne scopra la fine, il file non"
            + " va mai nell'archivio e lo spout non ne legge altri, mentre la documentazione dice \"After consuming"
            + " all the contents in the file, the file will be moved\"")
    void mt8FileAckedBeforeItsEndIsArchived() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt", "uno");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = open(spout, confWithAckers(1));
        callNextTuple(spout, 1);
        spout.ack(emissions(collector).get(0).messageId());
        callNextTuple(spout, CALLS);
        assertArchived("a.txt");

        writeSourceFile("b.txt", "due");
        callNextTuple(spout, CALLS);
        assertEquals(List.of("uno", "due"), emittedLines(collector));
    }

    private boolean nextTupleRecordsProgress(HdfsSpout spout) throws IOException {
        long sizeBefore = lockSize();
        callNextTuple(spout, 1);
        return lockSize() > sizeBefore;
    }

    private long lockSize() throws IOException {
        return Files.size(lockFile(DATA_FILE));
    }

    private HdfsSpout baseSpout() {
        return spoutWith(TEXT_READER);
    }

    private HdfsSpout spoutWith(String readerType) {
        return new HdfsSpout()
                .setReaderType(readerType)
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(dir(SOURCE).toString())
                .setArchiveDir(dir(ARCHIVE).toString())
                .setBadFilesDir(dir(BAD_FILES).toString())
                .withOutputFields(OUTPUT_FIELD);
    }

    private static Map<String, Object> confWithAckers(int ackerExecutors) {
        Map<String, Object> conf = new HashMap<>();
        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, ackerExecutors);
        return conf;
    }

    private SpoutOutputCollector open(HdfsSpout spout, Map<String, Object> conf) {
        TopologyContext context = mock(TopologyContext.class);
        when(context.getThisTaskId()).thenReturn(TASK_ID);
        when(context.getThisComponentId()).thenReturn(COMPONENT_ID);
        SpoutOutputCollector collector = mock(SpoutOutputCollector.class);
        spout.open(conf, context, collector);
        openedSpout = spout;
        return collector;
    }

    private static void callNextTuple(HdfsSpout spout, int times) {
        for (int call = 0; call < times; call++) {
            spout.nextTuple();
        }
    }

    private void createDirectories(String... names) throws IOException {
        for (String name : names) {
            Files.createDirectory(dir(name));
        }
    }

    private void writeSourceFile(String fileName, String... lines) throws IOException {
        Files.write(dir(SOURCE).resolve(fileName), List.of(lines));
    }

    private Path dir(String name) {
        return workDir.resolve(name);
    }

    private Path lockFile(String fileName) {
        return dir(SOURCE).resolve(".lock").resolve(fileName);
    }

    private void assertArchived(String fileName) {
        assertTrue(Files.exists(dir(ARCHIVE).resolve(fileName)));
        assertFalse(Files.exists(dir(SOURCE).resolve(fileName + IN_PROGRESS_SUFFIX)));
        assertFalse(Files.exists(lockFile(fileName)));
    }

    private static List<String> emittedLines(SpoutOutputCollector collector) {
        return emissions(collector).stream().map(Emission::line).toList();
    }

    // Tutti i casi usano lo stream predefinito: i primi due argomenti di emit sono la tupla e il message id.
    private static List<Emission> emissions(SpoutOutputCollector collector) {
        return mockingDetails(collector).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("emit"))
                .sorted(Comparator.comparingInt(Invocation::getSequenceNumber))
                .map(Invocation::getArguments)
                .map(arguments -> new Emission((String) ((List<?>) arguments[0]).get(0), arguments[1]))
                .toList();
    }

    private record Emission(String line, Object messageId) {
    }

    // Lettore personalizzato: legge il testo come quello predefinito e annota la chiusura.
    static class ClosingTextReader extends TextFileReader {

        private static boolean closed;

        public ClosingTextReader(FileSystem fs, org.apache.hadoop.fs.Path file, Map<String, Object> conf)
                throws IOException {
            super(fs, file, conf);
        }

        @Override
        public void close() {
            super.close();
            closed = true;
        }
    }
}
