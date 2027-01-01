package org.apache.storm.hdfs.spout;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.storm.Config;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.Invocation;

// Test aggiunti dopo la misura di copertura dei soli test black-box: ognuno chiude righe o rami che quelli
// non raggiungono. Gli oracoli vengono dalla documentazione o da ipotesi scritte prima di eseguire.
@Timeout(value = HdfsSpoutCFTest.TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
class HdfsSpoutCFTest {

    // Con il margine per l'avvio di Hadoop e di Mockito, che paga il primo caso della JVM.
    static final int TIMEOUT_SECONDS = 60;
    private static final int CALLS = 20;
    private static final String COMPONENT_ID = "hdfs-spout";
    private static final int TASK_ID = 1;
    private static final String TEXT_READER = "text";
    private static final String LOCAL_FS_URI = "file:///";
    private static final String OUTPUT_FIELD = "riga";
    private static final String SOURCE = "in";
    private static final String ARCHIVE = "done";
    private static final String BAD_FILES = "bad";
    private static final String LOCKS = "locks";
    private static final String DATA_FILE = "dati.txt";
    private static final String IN_PROGRESS_SUFFIX = ".inprogress";
    private static final Duration LONG_INACTIVITY = Duration.ofMinutes(10);
    // Hadoop scrive sul disco locale a blocchi di alcuni KB: con poche note di avanzamento
    // il file di lock resterebbe uguale.
    private static final int ACKED_RECORDS = 300;

    @TempDir
    Path workDir;

    private HdfsSpout openedSpout;

    @AfterEach
    void closeOpenedSpout() {
        if (openedSpout != null) {
            openedSpout.close();
        }
    }

    // open, impostazioni lette dalla conf: tutte quelle che hanno una chiave.
    @Test
    void cf1AllSettingsFromConfKeys() throws IOException {
        createDirectories(SOURCE);
        writeSourceFile("a.tmp", "ignorata");
        writeSourceFile("b.ignore", "uno");
        Map<String, Object> conf = confWithAckers(1);
        conf.put("hdfsspout.hdfs", LOCAL_FS_URI);
        conf.put("hdfsspout.reader.type", TEXT_READER);
        conf.put("hdfsspout.source.dir", pathOf(SOURCE));
        conf.put("hdfsspout.archive.dir", pathOf(ARCHIVE));
        conf.put("hdfsspout.badfiles.dir", pathOf(BAD_FILES));
        conf.put("hdfsspout.lock.dir", pathOf(LOCKS));
        conf.put("hdfsspout.ignore.suffix", ".tmp");
        conf.put("hdfsspout.commit.count", 100);
        conf.put("hdfsspout.commit.sec", 5);
        conf.put("hdfsspout.max.outstanding", 50);
        conf.put("hdfsspout.lock.timeout.sec", 60);
        conf.put("hdfsspout.clocks.insync", false);
        HdfsSpout spout = new HdfsSpout().withOutputFields(OUTPUT_FIELD);

        SpoutOutputCollector collector = open(spout, conf);
        callNextTuple(spout, CALLS);

        assertEquals(pathPart(dir(LOCKS)), pathPart(spout.getLockDirPath()));
        assertEquals(List.of(List.of("uno")), emittedValues(collector));
    }

    @Test
    void cf2HdfsUriNeverSet() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        assertOpenFails(new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setSourceDir(pathOf(SOURCE))
                .setArchiveDir(pathOf(ARCHIVE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .withOutputFields(OUTPUT_FIELD));
    }

    @Test
    void cf3BadFilesDirNeverSet() throws IOException {
        createDirectories(SOURCE, ARCHIVE);

        assertOpenFails(new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(pathOf(SOURCE))
                .setArchiveDir(pathOf(ARCHIVE))
                .withOutputFields(OUTPUT_FIELD));
    }

    // validateOrMakeDir, tre modi in cui la cartella dell'archivio non si può avere (cf4, cf5 e cf6).
    @Test
    void cf4ArchiveDirIsAFile() throws IOException {
        createDirectories(SOURCE, BAD_FILES);
        Files.createFile(dir(ARCHIVE));

        assertOpenFails(baseSpout());
    }

    @Test
    void cf5ArchiveDirBelowAFile() throws IOException {
        createDirectories(SOURCE, BAD_FILES);
        Path file = Files.createFile(dir("file"));

        assertOpenFails(spoutWith(TEXT_READER, file.resolve(ARCHIVE).toString()));
    }

    @Test
    void cf6ArchiveDirCannotBeCreated() throws IOException {
        createDirectories(SOURCE, BAD_FILES, "chiusa");
        denyWriting("chiusa");

        assertOpenFails(spoutWith(TEXT_READER, dir("chiusa").resolve(ARCHIVE).toString()));

        allowWriting("chiusa");
    }

    // checkValidReader, tre classi che non possono fare da lettore (cf7, cf8 e cf9).
    @Test
    void cf7ReaderClassNotFound() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        assertOpenFails(spoutWith("org.example.LettoreInesistente"));
    }

    @Test
    void cf8ReaderWithoutExpectedConstructor() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        assertOpenFails(spoutWith(ReaderWithoutExpectedConstructor.class.getName()));
    }

    @Test
    void cf9ReaderClassIsNotAFileReader() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        assertOpenFails(spoutWith(NotAFileReader.class.getName()));
    }

    // open, impostazioni del client HDFS: con il file system locale si vede solo che non ostacolano la lettura.
    @Test
    void cf10HdfsClientSettingsUnderCustomKey() throws IOException {
        Map<String, Object> conf = confWithAckers(1);
        conf.put("hdfs.client", Map.of("dfs.client.use.datanode.hostname", "true", "hdfs.password", "segreta"));

        assertReadsBaseFile(baseSpout().withConfigKey("hdfs.client"), conf);
    }

    @Test
    void cf11NullHdfsClientSettings() throws IOException {
        Map<String, Object> conf = confWithAckers(1);
        conf.put("hdfs.config", null);

        assertReadsBaseFile(baseSpout(), conf);
    }

    // nextTuple, IOException dal lettore: non è un errore di parsing, quindi il file non è rovinato.
    @Test
    void cf12ReadErrorDoesNotStopTheFile() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", FaultyTextReader.READ_ERROR, "due");
        HdfsSpout spout = spoutWith(FaultyTextReader.class.getName());
        SpoutOutputCollector collector = open(spout, confWithAckers(0));

        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));

        assertEquals(List.of(List.of("uno"), List.of("due")), emittedValues(collector));
        assertEquals(0, countEntries(dir(BAD_FILES)));
    }

    // nextTuple e markFileAsBad, ParseException dal lettore; poi ack di una tupla del file già scartato.
    @Test
    void cf13UnparsableFileIsMovedAndLateAckIsHarmless() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt", "uno", FaultyTextReader.PARSE_ERROR, "due");
        HdfsSpout spout = spoutWith(FaultyTextReader.class.getName());
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        callNextTuple(spout, CALLS);
        assertEquals(1, countEntries(dir(BAD_FILES)));
        assertFalse(Files.exists(sourceFile("a.txt")));
        assertFalse(Files.exists(sourceFile("a.txt" + IN_PROGRESS_SUFFIX)));

        assertDoesNotThrow(() -> spout.ack(emissions(collector).get(0).messageId()));
        writeSourceFile("b.txt", "tre");
        callNextTuple(spout, CALLS);
        assertEquals(List.of(List.of("uno"), List.of("tre")), emittedValues(collector));
    }

    // markFileAsDone: il file finito non si può archiviare.
    @Test
    void cf14FinishedFileCannotBeArchived() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES, LOCKS);
        writeSourceFile("a.txt", "uno");

        assertReadsNextFileAfterDeniedWriting(baseSpout().setLockDir(pathOf(LOCKS)), SOURCE);
    }

    @Test
    void cf15UnparsableFileCannotBeMoved() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES, LOCKS);
        writeSourceFile("a.txt", "uno", FaultyTextReader.PARSE_ERROR);
        HdfsSpout spout = spoutWith(FaultyTextReader.class.getName()).setLockDir(pathOf(LOCKS));

        assertReadsNextFileAfterDeniedWriting(spout, SOURCE);
    }

    // renameToInProgressFile: il file resta com'è, senza lock, e si legge quando la sorgente torna scrivibile.
    @Test
    void cf16FileCannotBeRenamedInProgress() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES, LOCKS);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout().setLockDir(pathOf(LOCKS));
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        denyWriting(SOURCE);
        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));
        assertTrue(emissions(collector).isEmpty());
        assertEquals(0, countEntries(dir(LOCKS)));

        allowWriting(SOURCE);
        callNextTuple(spout, CALLS);
        assertEquals(List.of(List.of("uno"), List.of("due")), emittedValues(collector));
    }

    @Test
    void cf17FileLockedByAnotherSpoutIsSkipped() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile("a.txt", "uno");
        writeSourceFile("b.txt", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = open(spout, confWithAckers(0));
        String otherSpoutLock = writeLockOfAnotherSpout("a.txt", Instant.now());

        callNextTuple(spout, CALLS);

        assertEquals(List.of(List.of("due")), emittedValues(collector));
        assertTrue(Files.exists(sourceFile("a.txt")));
        assertEquals(otherSpoutLock, Files.readString(lockFile("a.txt")));
    }

    // releaseLockAndLog e pickNextFile: il lock del file finito non si può cancellare e non se ne possono creare altri.
    @Test
    void cf18LockCannotBeDeleted() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES, LOCKS);
        writeSourceFile("a.txt", "uno");

        assertReadsNextFileAfterDeniedWriting(baseSpout().setLockDir(pathOf(LOCKS)), LOCKS);
    }

    // commitProgress e canCommitNow, criterio dei record: stesso ingresso, attivo (cf19) e disattivato (cf20).
    @Test
    void cf19ProgressIsRecordedAfterEveryRecord() throws IOException {
        assertTrue(lockGrowthAfterAcks(baseSpout().setCommitFrequencyCount(1)) > 0);
    }

    @Test
    void cf20ZeroCommitCountDisablesTheCriterion() throws IOException {
        assertEquals(0, lockGrowthAfterAcks(baseSpout().setCommitFrequencyCount(0)));
    }

    // getOldestExpiredLock, DIRLOCK già presente: di un altro spout finché è recente, abbandonato dopo il timeout.
    @Test
    void cf21DirLockOfAnotherSpoutIsRemovedOnlyWhenStale() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        HdfsSpout spout = baseSpout();
        open(spout, confWithAckers(1));
        Path dirLock = Files.createFile(lockFile("DIRLOCK"));

        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));
        assertTrue(Files.exists(dirLock));

        Files.setLastModifiedTime(dirLock, FileTime.from(Instant.now().minus(LONG_INACTIVITY)));
        callNextTuple(spout, CALLS);
        assertFalse(Files.exists(dirLock));
    }

    // getOldestExpiredLock, orologi non sincronizzati: il lock vecchio si osserva per la durata del timeout
    // e, se intanto l'altro spout lo aggiorna, non è abbandonato.
    @Test
    void cf22LockUpdatedDuringTheTimeoutIsLeftAlone() throws IOException, InterruptedException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE + IN_PROGRESS_SUFFIX, "uno");
        HdfsSpout spout = baseSpout().setClocksInSync(false).setLockTimeoutSec(1);
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        writeLockOfAnotherSpout(DATA_FILE, Instant.now().minus(LONG_INACTIVITY));
        callNextTuple(spout, CALLS);
        Thread.sleep(Duration.ofMillis(1500));
        String updatedLock = writeLockOfAnotherSpout(DATA_FILE, Instant.now());
        callNextTuple(spout, CALLS);

        assertTrue(emissions(collector).isEmpty());
        assertTrue(Files.exists(sourceFile(DATA_FILE + IN_PROGRESS_SUFFIX)));
        assertEquals(updatedLock, Files.readString(lockFile(DATA_FILE)));
    }

    // createFileReader, lettore di sequenze: un solo record.
    @Test
    void cf23SequenceFileWithOneRecord() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceSequenceFile("dati.seq", new IntWritable(1), new Text("uno"));
        HdfsSpout spout = spoutWith("seq");
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        callNextTuple(spout, CALLS);
        assertEquals(List.of(List.of("1", "uno")), emittedValues(collector));

        spout.ack(emissions(collector).get(0).messageId());
        callNextTuple(spout, CALLS);
        assertArchived("dati.seq");
    }

    // createFileReader, il costruttore del lettore personalizzato lancia per un file solo.
    @Test
    void cf24FileWhoseReaderCannotBeCreatedIsSkipped() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(FaultyTextReader.UNREADABLE_FILE, "uno");
        writeSourceFile(DATA_FILE, "due");
        HdfsSpout spout = spoutWith(FaultyTextReader.class.getName());
        SpoutOutputCollector collector = open(spout, confWithAckers(0));

        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));

        assertEquals(List.of(List.of("due")), emittedValues(collector));
        assertFalse(Files.exists(lockFile(FaultyTextReader.UNREADABLE_FILE)));
    }

    // ack e fail con 0 acker: l'affidabilità è disattivata, quindi la tupla fallita non si ripete.
    @Test
    void cf25AckAndFailWithoutAckersHaveNoEffect() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");
        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = open(spout, confWithAckers(0));

        callNextTuple(spout, 1);
        spout.ack(emissions(collector).get(0).messageId());
        callNextTuple(spout, 1);
        spout.fail(emissions(collector).get(1).messageId());
        callNextTuple(spout, CALLS);

        assertEquals(List.of(List.of("uno"), List.of("due")), emittedValues(collector));
        assertArchived(DATA_FILE);
    }

    private void assertOpenFails(HdfsSpout spout) {
        Map<String, Object> conf = confWithAckers(1);

        assertThrows(Exception.class, () -> open(spout, conf));
    }

    private void assertReadsBaseFile(HdfsSpout spout, Map<String, Object> conf) throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");

        SpoutOutputCollector collector = open(spout, conf);
        callNextTuple(spout, CALLS);

        assertEquals(List.of(List.of("uno"), List.of("due")), emittedValues(collector));
    }

    // cf14, cf15 e cf18: a.txt è già nella sorgente; la cartella si chiude dopo la sua prima riga e poi si riapre.
    private void assertReadsNextFileAfterDeniedWriting(HdfsSpout spout, String closedDir) throws IOException {
        SpoutOutputCollector collector = open(spout, confWithAckers(0));
        callNextTuple(spout, 1);

        denyWriting(closedDir);
        assertDoesNotThrow(() -> callNextTuple(spout, CALLS));

        allowWriting(closedDir);
        writeSourceFile("b.txt", "due");
        callNextTuple(spout, CALLS);
        assertEquals(List.of(List.of("uno"), List.of("due")), emittedValues(collector));
    }

    // cf19 e cf20: un record in più di quelli confermati tiene il file aperto, e quindi il suo lock.
    private long lockGrowthAfterAcks(HdfsSpout spout) throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, IntStream.rangeClosed(0, ACKED_RECORDS).mapToObj(Integer::toString)
                .toArray(String[]::new));
        SpoutOutputCollector collector = open(spout, confWithAckers(1));

        callNextTuple(spout, ACKED_RECORDS);
        long sizeBeforeAcks = Files.size(lockFile(DATA_FILE));
        emissions(collector).forEach(emission -> spout.ack(emission.messageId()));
        return Files.size(lockFile(DATA_FILE)) - sizeBeforeAcks;
    }

    private HdfsSpout baseSpout() {
        return spoutWith(TEXT_READER);
    }

    private HdfsSpout spoutWith(String readerType) {
        return spoutWith(readerType, pathOf(ARCHIVE));
    }

    private HdfsSpout spoutWith(String readerType, String archiveDir) {
        return new HdfsSpout()
                .setReaderType(readerType)
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(pathOf(SOURCE))
                .setArchiveDir(archiveDir)
                .setBadFilesDir(pathOf(BAD_FILES))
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

    private void denyWriting(String name) {
        assertTrue(dir(name).toFile().setWritable(false));
    }

    private void allowWriting(String name) {
        assertTrue(dir(name).toFile().setWritable(true));
    }

    private void writeSourceFile(String fileName, String... lines) throws IOException {
        String content = Arrays.stream(lines).map(line -> line + "\n").collect(Collectors.joining());
        Files.writeString(sourceFile(fileName), content);
    }

    // Il writer scrive accanto al file anche un checksum (.crc): si scrive fuori dalla sorgente
    // e si sposta il solo file.
    private void writeSourceSequenceFile(String fileName, IntWritable key, Text value) throws IOException {
        createDirectories("seq");
        Path written = dir("seq").resolve(fileName);
        try (SequenceFile.Writer writer = SequenceFile.createWriter(new Configuration(),
                SequenceFile.Writer.file(new org.apache.hadoop.fs.Path(written.toUri())),
                SequenceFile.Writer.keyClass(IntWritable.class),
                SequenceFile.Writer.valueClass(Text.class))) {
            writer.append(key, value);
        }
        Files.move(written, sourceFile(fileName));
    }

    // Lock di un altro spout: stesso nome del file di dati e una nota nel formato di FileLock.LogEntry.
    private String writeLockOfAnotherSpout(String dataFile, Instant lastUpdate) throws IOException {
        String note = new FileLock.LogEntry(lastUpdate.toEpochMilli(), "altro-spout", "0").toString();
        Files.writeString(lockFile(dataFile), note);
        Files.setLastModifiedTime(lockFile(dataFile), FileTime.from(lastUpdate));
        return note;
    }

    private Path dir(String name) {
        return workDir.resolve(name);
    }

    private String pathOf(String name) {
        return dir(name).toString();
    }

    private Path sourceFile(String fileName) {
        return dir(SOURCE).resolve(fileName);
    }

    private Path lockFile(String fileName) {
        return dir(SOURCE).resolve(".lock").resolve(fileName);
    }

    private static String pathPart(Path localPath) {
        return pathPart(new org.apache.hadoop.fs.Path(localPath.toString()));
    }

    private static String pathPart(org.apache.hadoop.fs.Path hadoopPath) {
        return org.apache.hadoop.fs.Path.getPathWithoutSchemeAndAuthority(hadoopPath).toString();
    }

    private static long countEntries(Path directory) throws IOException {
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.count();
        }
    }

    private void assertArchived(String fileName) {
        assertTrue(Files.exists(dir(ARCHIVE).resolve(fileName)));
        assertFalse(Files.exists(sourceFile(fileName + IN_PROGRESS_SUFFIX)));
        assertFalse(Files.exists(lockFile(fileName)));
    }

    private static List<List<String>> emittedValues(SpoutOutputCollector collector) {
        return emissions(collector).stream().map(Emission::values).toList();
    }

    // Tutti i casi usano lo stream predefinito: i primi due argomenti di emit sono la tupla e il message id.
    private static List<Emission> emissions(SpoutOutputCollector collector) {
        return mockingDetails(collector).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("emit"))
                .sorted(Comparator.comparingInt(Invocation::getSequenceNumber))
                .map(Invocation::getArguments)
                .map(arguments -> new Emission(((List<?>) arguments[0]).stream().map(String::valueOf).toList(),
                        arguments[1]))
                .toList();
    }

    private record Emission(List<String> values, Object messageId) {
    }

    // Lettore personalizzato: legge il testo come quello predefinito, ma dà a comando gli errori
    // che un file di testo non può provocare.
    static class FaultyTextReader extends TextFileReader {

        static final String READ_ERROR = "errore di lettura";
        static final String PARSE_ERROR = "errore di parsing";
        static final String UNREADABLE_FILE = "illeggibile.txt";

        public FaultyTextReader(FileSystem fs, org.apache.hadoop.fs.Path file, Map<String, Object> conf)
                throws IOException {
            super(fs, file, conf);
            if (file.getName().startsWith(UNREADABLE_FILE)) {
                close();
                throw new IOException("Lettore non creato per " + file);
            }
        }

        @Override
        public List<Object> next() throws IOException, ParseException {
            List<Object> values = super.next();
            if (List.of(READ_ERROR).equals(values)) {
                throw new IOException(READ_ERROR);
            }
            if (List.of(PARSE_ERROR).equals(values)) {
                throw new ParseException(PARSE_ERROR, null);
            }
            return values;
        }
    }

    static class ReaderWithoutExpectedConstructor extends TextFileReader {

        public ReaderWithoutExpectedConstructor(FileSystem fs, org.apache.hadoop.fs.Path file) throws IOException {
            super(fs, file, Map.of());
        }
    }

    static class NotAFileReader {

        public NotAFileReader(FileSystem fs, org.apache.hadoop.fs.Path file, Map<String, Object> conf) {
        }
    }
}
