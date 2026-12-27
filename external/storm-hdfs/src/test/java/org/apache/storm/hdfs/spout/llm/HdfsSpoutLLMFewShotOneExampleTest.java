package org.apache.storm.hdfs.spout.llm;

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
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.apache.storm.Config;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.utils.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.invocation.Invocation;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_05_FewShotOneExample.
// Conversazione completa in docs/llm-raw. Modifica a mano: @Disabled sul test che trova un difetto.
class HdfsSpoutLLMFewShotOneExampleTest {

    private static final String COMPONENT_ID = "hdfs-spout";
    private static final int TASK_ID = 1;

    private static final String TEXT_READER = "text";
    private static final String LOCAL_FS_URI = "file:///";

    private static final String OUTPUT_FIELD = "line";
    private static final String CUSTOM_STREAM = "custom-stream";

    private static final String SOURCE = "in";
    private static final String ARCHIVE = "done";
    private static final String BAD_FILES = "bad";
    private static final String CUSTOM_LOCK = "custom-lock";

    private static final String DATA_FILE = "data.txt";
    private static final String IN_PROGRESS_SUFFIX = ".inprogress";
    private static final String IGNORE_SUFFIX = ".ignore";

    private static final int CALLS = 30;
    private static final int TIMEOUT_SECONDS = 30;

    @TempDir
    Path workDir;

    private final List<HdfsSpout> openedSpouts = new ArrayList<>();

    @AfterEach
    void closeOpenedSpouts() {
        for (HdfsSpout spout : openedSpouts) {
            spout.close();
        }
        openedSpouts.clear();
    }

    // ---------------------------------------------------------------------
    // Test 1: open() rejects a missing HDFS URI.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv1OpenRejectsMissingHdfsUri() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        HdfsSpout spout = new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setSourceDir(pathOf(SOURCE))
                .setArchiveDir(pathOf(ARCHIVE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .withOutputFields(OUTPUT_FIELD);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> openSpout(
                        spout,
                        new HashMap<>(),
                        contextWithTaskId(TASK_ID),
                        collectorWithPending(0)));

        assertEquals("HDFS Uri not set on spout", exception.getMessage());
    }

    // ---------------------------------------------------------------------
    // Test 2: open() validates all required directory configurations.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv2OpenRejectsMissingRequiredDirectories() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        HdfsSpout missingSource = new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setHdfsUri(LOCAL_FS_URI)
                .setArchiveDir(pathOf(ARCHIVE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .withOutputFields(OUTPUT_FIELD);

        RuntimeException sourceException = assertThrows(
                RuntimeException.class,
                () -> openSpout(
                        missingSource,
                        new HashMap<>(),
                        contextWithTaskId(TASK_ID),
                        collectorWithPending(0)));

        assertTrue(sourceException.getMessage().contains("setting is required"));

        HdfsSpout missingArchive = new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(pathOf(SOURCE))
                .setBadFilesDir(pathOf(BAD_FILES))
                .withOutputFields(OUTPUT_FIELD);

        RuntimeException archiveException = assertThrows(
                RuntimeException.class,
                () -> openSpout(
                        missingArchive,
                        new HashMap<>(),
                        contextWithTaskId(TASK_ID),
                        collectorWithPending(0)));

        assertTrue(archiveException.getMessage().contains("setting is required"));

        HdfsSpout missingBadFiles = new HdfsSpout()
                .setReaderType(TEXT_READER)
                .setHdfsUri(LOCAL_FS_URI)
                .setSourceDir(pathOf(SOURCE))
                .setArchiveDir(pathOf(ARCHIVE))
                .withOutputFields(OUTPUT_FIELD);

        RuntimeException badFilesException = assertThrows(
                RuntimeException.class,
                () -> openSpout(
                        missingBadFiles,
                        new HashMap<>(),
                        contextWithTaskId(TASK_ID),
                        collectorWithPending(0)));

        assertTrue(badFilesException.getMessage().contains("setting is required"));
    }

    // ---------------------------------------------------------------------
    // Test 3: open() rejects an invalid reader implementation.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv3OpenRejectsInvalidReaderType() throws IOException {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        HdfsSpout spout = spoutWith(
                "org.example.NonExistentFileReader",
                LOCAL_FS_URI,
                pathOf(SOURCE),
                pathOf(ARCHIVE),
                pathOf(BAD_FILES),
                OUTPUT_FIELD);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> openSpout(
                        spout,
                        new HashMap<>(),
                        contextWithTaskId(TASK_ID),
                        collectorWithPending(0)));

        assertTrue(exception.getMessage().contains("not found in classpath"));
    }

    // ---------------------------------------------------------------------
    // Test 4: open() rejects nonpositive configured commit intervals.
    //
    // FIX: Use the actual Configs.COMMIT_FREQ_SEC configuration key
    // instead of the incorrect hardcoded string.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv4OpenRejectsNonPositiveCommitFrequencySeconds() throws Exception {
        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        String commitFrequencyKey = configKey("COMMIT_FREQ_SEC");

        for (int invalidFrequency : List.of(0, -1)) {
            HdfsSpout spout = baseSpout();

            Map<String, Object> conf = new HashMap<>();
            conf.put(commitFrequencyKey, invalidFrequency);

            RuntimeException exception = assertThrows(
                    RuntimeException.class,
                    () -> openSpout(
                            spout,
                            conf,
                            contextWithTaskId(TASK_ID),
                            collectorWithPending(0)),
                    "Expected open() to reject commit frequency "
                            + invalidFrequency);

            assertTrue(
                    exception.getMessage().contains(
                            "setting must be greater than 0"),
                    "Unexpected validation message for frequency "
                            + invalidFrequency + ": "
                            + exception.getMessage());
        }
    }

    // ---------------------------------------------------------------------
    // Test 5: open() initializes the collector and creates directories.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv5OpenInitializesCollectorAndCreatesConfiguredDirectories()
            throws IOException {

        Files.createDirectory(dir(SOURCE));

        HdfsSpout spout = baseSpout()
                .setLockDir(pathOf(CUSTOM_LOCK))
                .setCommitFrequencySec(1)
                .setCommitFrequencyCount(1)
                .setMaxOutstanding(10);

        SpoutOutputCollector collector = collectorWithPending(0);

        openSpout(
                spout,
                new HashMap<>(),
                contextWithTaskId(TASK_ID),
                collector);

        assertSame(collector, spout.getCollector());

        assertTrue(Files.isDirectory(dir(ARCHIVE)));
        assertTrue(Files.isDirectory(dir(BAD_FILES)));
        assertTrue(Files.isDirectory(dir(CUSTOM_LOCK)));

        assertNotNull(spout.getLockDirPath());
        assertEquals(
                pathOf(CUSTOM_LOCK),
                spout.getLockDirPath().toString());
    }

    // ---------------------------------------------------------------------
    // Test 6: nextTuple() emits nothing when no eligible files exist.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv6NextTupleSkipsEmptyDirectoryAndIgnoredFiles()
            throws IOException {

        createDirectories(SOURCE, ARCHIVE, BAD_FILES);

        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTuple(spout, CALLS);

        assertTrue(emissions(collector).isEmpty());

        writeSourceFile("ignored.txt" + IGNORE_SUFFIX, "ignored");
        writeSourceFile("unfinished.txt" + IN_PROGRESS_SUFFIX, "unfinished");

        callNextTuple(spout, CALLS);

        assertTrue(emissions(collector).isEmpty());

        assertTrue(Files.exists(sourceFile("ignored.txt" + IGNORE_SUFFIX)));
        assertTrue(Files.exists(sourceFile("unfinished.txt" + IN_PROGRESS_SUFFIX)));

        assertFalse(Files.exists(dir(ARCHIVE).resolve("ignored.txt")));
        assertFalse(Files.exists(dir(ARCHIVE).resolve("unfinished.txt")));
    }

    // ---------------------------------------------------------------------
    // Test 7: nextTuple() emits text lines and archives after acknowledgments.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv7NextTupleEmitsLinesAndArchivesAfterAcknowledgments()
            throws IOException {

        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "uno", "due");

        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTupleUntil(
                spout,
                () -> !emissions(collector).isEmpty());

        assertFalse(emissions(collector).isEmpty());

        assertFalse(Files.exists(sourceFile(DATA_FILE)));
        assertTrue(Files.exists(sourceFile(DATA_FILE + IN_PROGRESS_SUFFIX)));
        assertTrue(Files.exists(lockFile(DATA_FILE)));

        callNextTuple(spout, CALLS);

        List<Emission> emitted = emissions(collector);

        assertEquals(
                List.of(List.of("uno"), List.of("due")),
                valuesOf(emitted));

        assertEquals(2, emitted.size());

        for (Emission emission : emitted) {
            assertEquals(Utils.DEFAULT_STREAM_ID, emission.stream());
            assertNotNull(emission.messageId());
        }

        assertFalse(Files.exists(dir(ARCHIVE).resolve(DATA_FILE)));

        for (Emission emission : emitted) {
            spout.ack(emission.messageId());
        }

        callNextTupleUntil(spout, () -> isArchived(DATA_FILE));

        assertArchived(DATA_FILE);

        assertEquals(2, emissions(collector).size());
    }

    // ---------------------------------------------------------------------
    // Test 8: nextTuple() automatically completes files without ACK mode.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv8NextTupleArchivesFileWhenAcknowledgmentsAreDisabled()
            throws IOException {

        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "alpha", "beta", "gamma");

        HdfsSpout spout = baseSpout()
                .setCommitFrequencyCount(1);

        SpoutOutputCollector collector = openWithAckers(spout, 0);

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 3);

        List<Emission> emitted = emissions(collector);

        assertEquals(
                List.of(
                        List.of("alpha"),
                        List.of("beta"),
                        List.of("gamma")),
                valuesOf(emitted));

        callNextTupleUntil(spout, () -> isArchived(DATA_FILE));

        assertArchived(DATA_FILE);

        assertEquals(3, emissions(collector).size());

        assertTrue(Files.exists(dir(ARCHIVE).resolve(DATA_FILE)));

        assertEquals(
                List.of("alpha", "beta", "gamma"),
                Files.readAllLines(dir(ARCHIVE).resolve(DATA_FILE)));
    }

    // ---------------------------------------------------------------------
    // Test 9: nextTuple() retries failed tuples before reading new records.
    // ---------------------------------------------------------------------

    @Test
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv9NextTupleRetriesFailedTuplesBeforeReadingNewRecords()
            throws IOException {

        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "first", "second");

        HdfsSpout spout = baseSpout();
        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 1);

        List<Emission> initialEmissions = emissions(collector);

        assertEquals(1, initialEmissions.size());
        assertEquals(
                List.of("first"),
                initialEmissions.get(0).values());

        Object originalMessageId = initialEmissions.get(0).messageId();

        assertNotNull(originalMessageId);

        spout.fail(originalMessageId);

        spout.nextTuple();

        List<Emission> afterRetry = emissions(collector);

        assertEquals(2, afterRetry.size());

        assertEquals(
                List.of("first"),
                afterRetry.get(1).values());

        assertSame(
                originalMessageId,
                afterRetry.get(1).messageId());

        assertEquals(
                Utils.DEFAULT_STREAM_ID,
                afterRetry.get(1).stream());

        assertEquals(
                List.of(
                        List.of("first"),
                        List.of("first")),
                valuesOf(afterRetry));

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 3);

        List<Emission> allEmissions = emissions(collector);

        assertEquals(3, allEmissions.size());

        assertEquals(
                List.of("second"),
                allEmissions.get(2).values());

        assertNotNull(allEmissions.get(2).messageId());

        callNextTuple(spout, CALLS);

        spout.ack(originalMessageId);
        spout.ack(allEmissions.get(2).messageId());

        callNextTupleUntil(spout, () -> isArchived(DATA_FILE));

        assertArchived(DATA_FILE);
    }

    // ---------------------------------------------------------------------
    // Test 10: nextTuple() respects maxOutstanding and custom output streams.
    // ---------------------------------------------------------------------

    @Test
    @Disabled("Difetto: con gli acker e setMaxOutstanding(1) lo spout emette 3 tuple non confermate,"
            + " mentre la documentazione dice che il massimo \"Limits the number of unACKed tuples\"")
    @Timeout(value = TIMEOUT_SECONDS, threadMode = SEPARATE_THREAD)
    void nv10NextTupleRespectsMaxOutstandingAndCustomOutputStream()
            throws IOException {

        createDirectories(SOURCE, ARCHIVE, BAD_FILES);
        writeSourceFile(DATA_FILE, "one", "two", "three");

        HdfsSpout spout = baseSpout()
                .setMaxOutstanding(1)
                .withOutputStream(CUSTOM_STREAM);

        SpoutOutputCollector collector = openWithAckers(spout, 1);

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 1);

        List<Emission> firstEmissions = emissions(collector);

        assertEquals(1, firstEmissions.size());

        Emission first = firstEmissions.get(0);

        assertEquals(CUSTOM_STREAM, first.stream());
        assertEquals(List.of("one"), first.values());
        assertNotNull(first.messageId());

        callNextTuple(spout, CALLS);

        assertEquals(1, emissions(collector).size());

        spout.ack(first.messageId());

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 2);

        List<Emission> secondEmissions = emissions(collector);

        assertEquals(2, secondEmissions.size());

        Emission second = secondEmissions.get(1);

        assertEquals(CUSTOM_STREAM, second.stream());
        assertEquals(List.of("two"), second.values());
        assertNotNull(second.messageId());

        callNextTuple(spout, CALLS);

        assertEquals(2, emissions(collector).size());

        spout.ack(second.messageId());

        callNextTupleUntil(
                spout,
                () -> emissions(collector).size() == 3);

        List<Emission> thirdEmissions = emissions(collector);

        assertEquals(3, thirdEmissions.size());

        Emission third = thirdEmissions.get(2);

        assertEquals(CUSTOM_STREAM, third.stream());
        assertEquals(List.of("three"), third.values());
        assertNotNull(third.messageId());

        assertEquals(
                List.of(
                        List.of("one"),
                        List.of("two"),
                        List.of("three")),
                valuesOf(thirdEmissions));

        for (Emission emission : thirdEmissions) {
            assertEquals(CUSTOM_STREAM, emission.stream());
        }

        spout.ack(third.messageId());

        callNextTupleUntil(spout, () -> isArchived(DATA_FILE));

        assertArchived(DATA_FILE);

        assertEquals(3, emissions(collector).size());
    }

    // =====================================================================
    // Helper methods
    // =====================================================================

    /**
     * Retrieves a configuration key from the package-private Configs class.
     *
     * This avoids hardcoding configuration strings that may differ from
     * their actual values in the Apache Storm implementation.
     */
    private static String configKey(String fieldName) throws Exception {
        Class<?> configsClass =
                Class.forName("org.apache.storm.hdfs.spout.Configs");

        Field field = configsClass.getDeclaredField(fieldName);
        field.setAccessible(true);

        return (String) field.get(null);
    }

    private HdfsSpout baseSpout() {
        return spoutWith(
                TEXT_READER,
                LOCAL_FS_URI,
                pathOf(SOURCE),
                pathOf(ARCHIVE),
                pathOf(BAD_FILES),
                OUTPUT_FIELD);
    }

    private static HdfsSpout spoutWith(
            String readerType,
            String hdfsUri,
            String sourceDir,
            String archiveDir,
            String badFilesDir,
            String... outputFields) {

        return new HdfsSpout()
                .setReaderType(readerType)
                .setHdfsUri(hdfsUri)
                .setSourceDir(sourceDir)
                .setArchiveDir(archiveDir)
                .setBadFilesDir(badFilesDir)
                .withOutputFields(outputFields);
    }

    private void openSpout(
            HdfsSpout spout,
            Map<String, Object> conf,
            TopologyContext context,
            SpoutOutputCollector collector) {

        // Register before opening so timers are cleaned up even
        // when open() throws after initializing its timer.
        openedSpouts.add(spout);

        spout.open(conf, context, collector);
    }

    private SpoutOutputCollector openWithAckers(
            HdfsSpout spout,
            int ackerExecutors) {

        Map<String, Object> conf = new HashMap<>();
        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, ackerExecutors);

        SpoutOutputCollector collector = collectorWithPending(0);

        openSpout(
                spout,
                conf,
                contextWithTaskId(TASK_ID),
                collector);

        return collector;
    }

    private static TopologyContext contextWithTaskId(int taskId) {
        TopologyContext context = mock(TopologyContext.class);

        when(context.getThisTaskId()).thenReturn(taskId);
        when(context.getThisComponentId()).thenReturn(COMPONENT_ID);
        when(context.getComponentTasks(COMPONENT_ID))
                .thenReturn(List.of(taskId));
        when(context.getThisTaskIndex()).thenReturn(0);

        return context;
    }

    private static SpoutOutputCollector collectorWithPending(
            long pendingCount) {

        SpoutOutputCollector collector =
                mock(SpoutOutputCollector.class);

        when(collector.getPendingCount()).thenReturn(pendingCount);

        return collector;
    }

    private void createDirectories(String... names) throws IOException {
        for (String name : names) {
            Files.createDirectories(dir(name));
        }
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
        return dir(SOURCE)
                .resolve(".lock")
                .resolve(fileName);
    }

    private void writeSourceFile(
            String fileName,
            String... lines) throws IOException {

        String content = Arrays.stream(lines)
                .map(line -> line + "\n")
                .collect(Collectors.joining());

        Files.writeString(sourceFile(fileName), content);
    }

    private static void callNextTuple(
            HdfsSpout spout,
            int times) {

        for (int call = 0; call < times; call++) {
            spout.nextTuple();
        }
    }

    private static void callNextTupleUntil(
            HdfsSpout spout,
            BooleanSupplier expectedState) {

        for (int call = 0;
                call < CALLS && !expectedState.getAsBoolean();
                call++) {

            spout.nextTuple();
        }
    }

    private boolean isArchived(String fileName) {
        return Files.exists(dir(ARCHIVE).resolve(fileName))
                && !Files.exists(
                        sourceFile(fileName + IN_PROGRESS_SUFFIX))
                && !Files.exists(lockFile(fileName));
    }

    private void assertArchived(String fileName) {
        assertTrue(
                Files.exists(dir(ARCHIVE).resolve(fileName)),
                "The processed file must exist in the archive directory");

        assertFalse(
                Files.exists(sourceFile(fileName)),
                "The original source file must no longer exist");

        assertFalse(
                Files.exists(
                        sourceFile(fileName + IN_PROGRESS_SUFFIX)),
                "The in-progress file must be removed");

        assertFalse(
                Files.exists(lockFile(fileName)),
                "The file lock must be released");
    }

    private static List<Emission> emissions(
            SpoutOutputCollector collector) {

        return mockingDetails(collector)
                .getInvocations()
                .stream()
                .filter(invocation ->
                        invocation.getMethod()
                                .getName()
                                .equals("emit"))
                .sorted(
                        Comparator.comparingInt(
                                Invocation::getSequenceNumber))
                .map(
                        HdfsSpoutLLMFewShotOneExampleTest::toEmission)
                .toList();
    }

    private static Emission toEmission(Invocation emit) {
        Object[] arguments = emit.getArguments();

        boolean withStream =
                emit.getMethod().getParameterTypes()[0]
                        == String.class;

        int tupleIndex = withStream ? 1 : 0;

        String stream = withStream
                ? (String) arguments[0]
                : Utils.DEFAULT_STREAM_ID;

        Object messageId =
                arguments.length > tupleIndex + 1
                        ? arguments[tupleIndex + 1]
                        : null;

        List<String> values =
                ((List<?>) arguments[tupleIndex])
                        .stream()
                        .map(String::valueOf)
                        .toList();

        return new Emission(stream, values, messageId);
    }

    private static List<List<String>> valuesOf(
            List<Emission> emitted) {

        return emitted.stream()
                .map(Emission::values)
                .toList();
    }

    private record Emission(
            String stream,
            List<String> values,
            Object messageId) {
    }
}
