package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.Config;
import org.apache.storm.hdfs.spout.Configs;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.mockito.ArgumentCaptor;
import org.mockito.Answers;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_04_ZeroShotDetailed.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.
/**
 * Comprehensive JUnit 5 tests for:
 *
 * HdfsSpout.open(Map<String, Object>, TopologyContext,
 *                SpoutOutputCollector)
 *
 * HdfsSpout.nextTuple()
 *
 * Equivalence classes:
 *
 * open():
 * 1. Null, empty, and valid configuration maps.
 * 2. Missing and present HDFS URI.
 * 3. Missing, valid, and invalid reader types.
 * 4. Missing, valid, and invalid directory paths.
 * 5. Default and explicitly configured values.
 * 6. ACK executors: negative, zero, and positive.
 * 7. Commit frequency: negative, zero, and positive.
 * 8. Maximum outstanding: zero and positive.
 * 9. Valid and invalid numeric configuration values.
 *
 * nextTuple():
 * 1. Empty and nonempty retry queue.
 * 2. ACK enabled and disabled.
 * 3. Outstanding tuple count below and at the limit.
 * 4. Reader returning a valid tuple.
 * 5. Reader returning null (EOF).
 * 6. Reader throwing IOException.
 * 7. File completely read and not completely read.
 * 8. Default and named output streams.
 * 9. Initial and incremented tuple counter.
 *
 * FileReader and FileOffset are package-private classes.
 * Reflection is used to avoid direct compile-time references
 * to those classes.
 *
 * Test libraries: JUnit 5 and Mockito only.
 */
public class HdfsSpoutLLMZeroShotDetailedTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId())
                .thenReturn("test-hdfs-spout");

        conf = new HashMap<>();

        conf.put(Configs.HDFS_URI, "file:///");
        conf.put(Configs.READER_TYPE, Configs.TEXT);

        conf.put(
                Configs.SOURCE_DIR,
                tempDir.resolve("source").toString()
        );

        conf.put(
                Configs.ARCHIVE_DIR,
                tempDir.resolve("archive").toString()
        );

        conf.put(
                Configs.BAD_DIR,
                tempDir.resolve("bad").toString()
        );

        conf.put(
                Configs.LOCK_DIR,
                tempDir.resolve("locks").toString()
        );

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);
    }

    @AfterEach
    void tearDown() {
        closeSafely(spout);
    }

    /**
     * Closes a spout only if its timer has been initialized.
     *
     * This is necessary because open() may throw an exception
     * before completing initialization.
     */
    private void closeSafely(HdfsSpout candidate) {
        if (candidate == null) {
            return;
        }

        try {
            Field timerField =
                    HdfsSpout.class.getDeclaredField("commitTimer");

            timerField.setAccessible(true);

            if (timerField.get(candidate) != null) {
                candidate.close();
            }
        } catch (Exception ignored) {
            // Cleanup must not hide the original test result.
        }
    }

    private void openSpout() {
        spout.open(conf, context, collector);
    }

    /**
     * Sets a private field using reflection.
     */
    private void setField(String name, Object value)
            throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(name);

        field.setAccessible(true);
        field.set(spout, value);
    }

    /**
     * Reads a private field using reflection.
     */
    private Object getField(String name)
            throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(name);

        field.setAccessible(true);

        return field.get(spout);
    }

    /**
     * Creates a Mockito mock of the package-private FileOffset
     * class without importing or referencing its type directly.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object mockFileOffset() throws Exception {

        Class offsetClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileOffset"
        );

        return mock(offsetClass);
    }

    /**
     * Creates a Mockito mock of the package-private FileReader.
     *
     * The Answer intercepts method invocations by method name,
     * avoiding compile-time access to FileReader.
     *
     * The supplied records are returned sequentially.
     * After all records have been consumed, next() returns null.
     *
     * readCounter records how many times next() was invoked.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object mockReader(
            final List<List<Object>> records,
            final AtomicInteger readCounter
    ) throws Exception {

        Class readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        final Path filePath = new Path(
                tempDir.resolve("source/test.txt.inprogress")
                        .toString()
        );

        final Object fileOffset = mockFileOffset();

        Answer<Object> answer = new Answer<Object>() {

            @Override
            public Object answer(InvocationOnMock invocation)
                    throws Throwable {

                String methodName =
                        invocation.getMethod().getName();

                if ("getFilePath".equals(methodName)) {
                    return filePath;
                }

                if ("getFileOffset".equals(methodName)) {
                    return fileOffset;
                }

                if ("next".equals(methodName)) {
                    int index = readCounter.getAndIncrement();

                    if (index < records.size()) {
                        return records.get(index);
                    }

                    return null;
                }

                if ("close".equals(methodName)) {
                    return null;
                }

                return Answers.RETURNS_DEFAULTS.answer(invocation);
            }
        };

        return mock(readerClass, answer);
    }

    /**
     * Creates a reader that throws IOException on the first
     * invocation of next(), then returns a valid tuple.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object mockFailingReader(
            final List<Object> recoveredTuple,
            final AtomicInteger readCounter
    ) throws Exception {

        Class readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        final Path filePath = new Path(
                tempDir.resolve("source/test.txt.inprogress")
                        .toString()
        );

        final Object fileOffset = mockFileOffset();

        Answer<Object> answer = new Answer<Object>() {

            @Override
            public Object answer(InvocationOnMock invocation)
                    throws Throwable {

                String methodName =
                        invocation.getMethod().getName();

                if ("getFilePath".equals(methodName)) {
                    return filePath;
                }

                if ("getFileOffset".equals(methodName)) {
                    return fileOffset;
                }

                if ("next".equals(methodName)) {
                    int invocationNumber =
                            readCounter.getAndIncrement();

                    if (invocationNumber == 0) {
                        throw new IOException(
                                "Simulated read failure"
                        );
                    }

                    if (invocationNumber == 1) {
                        return recoveredTuple;
                    }

                    return null;
                }

                if ("close".equals(methodName)) {
                    return null;
                }

                return Answers.RETURNS_DEFAULTS.answer(invocation);
            }
        };

        return mock(readerClass, answer);
    }

    /**
     * Installs a mocked FileReader into the spout.
     */
    private void prepareReader(Object reader)
            throws Exception {

        setField("reader", reader);
        setField("fileReadCompletely", false);
    }

    /**
     * TEST 1
     *
     * Equivalence classes:
     * - Null configuration.
     * - Empty configuration.
     * - Configuration missing HDFS URI.
     *
     * Boundary:
     * - Zero configuration entries.
     * - Configuration containing all required entries
     *   except the HDFS URI.
     */
    @Test
    void testOpenNullEmptyAndMissingHdfsUri() {

        assertThrows(
                NullPointerException.class,
                () -> spout.open(null, context, collector)
        );

        RuntimeException emptyException = assertThrows(
                RuntimeException.class,
                () -> spout.open(
                        Collections.emptyMap(),
                        context,
                        collector
                )
        );

        assertTrue(
                emptyException.getMessage()
                        .contains("HDFS Uri not set")
        );

        Map<String, Object> missingUri =
                new HashMap<>(conf);

        missingUri.remove(Configs.HDFS_URI);

        RuntimeException missingException = assertThrows(
                RuntimeException.class,
                () -> spout.open(
                        missingUri,
                        context,
                        collector
                )
        );

        assertTrue(
                missingException.getMessage()
                        .contains("HDFS Uri not set")
        );
    }

    /**
     * TEST 2
     *
     * Equivalence classes:
     * - Valid configuration.
     * - Values supplied through setters.
     * - Values supplied through configuration map.
     * - Missing optional lock directory.
     * - Missing ACK executor configuration.
     *
     * Checks:
     * - Setter precedence.
     * - Directory creation.
     * - Default lock directory.
     * - Collector initialization.
     * - ACK mode default.
     */
    @Test
    void testOpenValidConfigurationAndSetterPrecedence()
            throws Exception {

        java.nio.file.Path customSource =
                tempDir.resolve("custom-source");

        java.nio.file.Path customArchive =
                tempDir.resolve("custom-archive");

        java.nio.file.Path customBad =
                tempDir.resolve("custom-bad");

        Files.createDirectories(customSource);

        spout.setHdfsUri("file:///")
                .setReaderType(Configs.TEXT)
                .setSourceDir(customSource.toString())
                .setArchiveDir(customArchive.toString())
                .setBadFilesDir(customBad.toString())
                .withOutputFields("value");

        conf.put(Configs.HDFS_URI, "invalid-uri");

        conf.put(
                Configs.SOURCE_DIR,
                "/ignored-source"
        );

        conf.put(
                Configs.ARCHIVE_DIR,
                "/ignored-archive"
        );

        conf.put(
                Configs.BAD_DIR,
                "/ignored-bad"
        );

        conf.remove(Configs.LOCK_DIR);

        conf.remove(Config.TOPOLOGY_ACKER_EXECUTORS);

        openSpout();

        assertSame(
                collector,
                spout.getCollector()
        );

        assertEquals(
                "file:///",
                getField("hdfsUri")
        );

        assertEquals(
                Configs.TEXT,
                getField("readerType")
        );

        assertEquals(
                customSource.toString(),
                getField("sourceDir")
        );

        assertTrue(
                Files.isDirectory(customArchive)
        );

        assertTrue(
                Files.isDirectory(customBad)
        );

        Path expectedLockPath = new Path(
                customSource.toString()
                        + Path.SEPARATOR
                        + Configs.DEFAULT_LOCK_DIR
        );

        assertEquals(
                expectedLockPath,
                spout.getLockDirPath()
        );

        assertTrue(
                Files.isDirectory(
                        Paths.get(
                                spout.getLockDirPath()
                                        .toUri()
                                        .getPath()
                        )
                )
        );

        assertEquals(
                "test-hdfs-spout",
                getField("spoutId")
        );

        assertEquals(
                Boolean.TRUE,
                getField("ackEnabled")
        );

        assertNotNull(getField("tracker"));
        assertNotNull(getField("hdfs"));
        assertNotNull(getField("hdfsConfig"));
        assertNotNull(getField("commitTimer"));
    }

    /**
     * TEST 3
     *
     * Equivalence classes:
     * - Missing reader type.
     * - Missing source directory.
     * - Missing archive directory.
     * - Missing bad files directory.
     *
     * Each missing required directory is tested independently.
     */
    @Test
    void testOpenMissingReaderAndRequiredDirectories() {

        Map<String, Object> missingReader =
                new HashMap<>(conf);

        missingReader.remove(Configs.READER_TYPE);

        assertThrows(
                NullPointerException.class,
                () -> spout.open(
                        missingReader,
                        context,
                        collector
                )
        );

        String[] requiredDirectories = {
                Configs.SOURCE_DIR,
                Configs.ARCHIVE_DIR,
                Configs.BAD_DIR
        };

        for (String missingKey : requiredDirectories) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> candidateConf =
                    new HashMap<>(conf);

            candidateConf.remove(missingKey);

            try {
                RuntimeException exception = assertThrows(
                        RuntimeException.class,
                        () -> candidate.open(
                                candidateConf,
                                context,
                                collector
                        )
                );

                assertTrue(
                        exception.getMessage().contains(
                                missingKey
                                        + " setting is required"
                        ),
                        "Expected validation failure for "
                                + missingKey
                );

            } finally {
                closeSafely(candidate);
            }
        }
    }

    /**
     * TEST 4
     *
     * Equivalence classes:
     * - Invalid reader class.
     * - Malformed HDFS URI.
     * - Archive directory is a regular file.
     * - Bad files directory is a regular file.
     * - Lock directory is a regular file.
     *
     * Checks that invalid input is rejected.
     */
    @Test
    void testOpenInvalidReaderUriAndDirectoryTypes()
            throws Exception {

        Map<String, Object> invalidReader =
                new HashMap<>(conf);

        invalidReader.put(
                Configs.READER_TYPE,
                "non.existent.ReaderImplementation"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> spout.open(
                        invalidReader,
                        context,
                        collector
                )
        );

        HdfsSpout invalidUriSpout =
                new HdfsSpout();

        Map<String, Object> invalidUri =
                new HashMap<>(conf);

        invalidUri.put(
                Configs.HDFS_URI,
                "://invalid uri"
        );

        try {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> invalidUriSpout.open(
                            invalidUri,
                            context,
                            collector
                    )
            );
        } finally {
            closeSafely(invalidUriSpout);
        }

        java.nio.file.Path regularFile =
                tempDir.resolve("not-a-directory");

        Files.createFile(regularFile);

        String[] directoryKeys = {
                Configs.ARCHIVE_DIR,
                Configs.BAD_DIR,
                Configs.LOCK_DIR
        };

        for (String key : directoryKeys) {

            HdfsSpout candidate =
                    new HdfsSpout();

            Map<String, Object> candidateConf =
                    new HashMap<>(conf);

            candidateConf.put(
                    key,
                    regularFile.toString()
            );

            try {
                RuntimeException exception = assertThrows(
                        RuntimeException.class,
                        () -> candidate.open(
                                candidateConf,
                                context,
                                collector
                        )
                );

                assertTrue(
                        exception.getMessage()
                                .contains("directory is a file")
                );

            } finally {
                closeSafely(candidate);
            }
        }
    }

    /**
     * TEST 5
     *
     * Equivalence classes and boundaries:
     *
     * Commit frequency seconds:
     * - Negative: -1.
     * - Zero: 0.
     * - Positive: 1.
     *
     * ACK executors:
     * - Negative: -1.
     * - Zero: 0.
     * - Positive: 1.
     *
     * Maximum outstanding:
     * - Zero: 0.
     * - Positive: 1.
     *
     * Commit frequency count:
     * - Zero: 0.
     * - Positive: 1.
     *
     * Invalid numeric strings must be rejected.
     */
    @Test
    void testOpenNumericConfigurationBoundaries()
            throws Exception {

        for (int invalidSeconds : new int[]{-1, 0}) {

            HdfsSpout candidate =
                    new HdfsSpout();

            Map<String, Object> candidateConf =
                    new HashMap<>(conf);

            candidateConf.put(
                    Configs.COMMIT_FREQ_SEC,
                    invalidSeconds
            );

            try {
                RuntimeException exception = assertThrows(
                        RuntimeException.class,
                        () -> candidate.open(
                                candidateConf,
                                context,
                                collector
                        )
                );

                assertTrue(
                        exception.getMessage().contains(
                                "setting must be greater than 0"
                        )
                );

            } finally {
                closeSafely(candidate);
            }
        }

        String[] numericKeys = {
                Configs.LOCK_TIMEOUT,
                Configs.COMMIT_FREQ_COUNT,
                Configs.COMMIT_FREQ_SEC,
                Configs.MAX_OUTSTANDING,
                Config.TOPOLOGY_ACKER_EXECUTORS
        };

        for (String key : numericKeys) {

            HdfsSpout candidate =
                    new HdfsSpout();

            Map<String, Object> candidateConf =
                    new HashMap<>(conf);

            candidateConf.put(
                    key,
                    "not-an-integer"
            );

            try {
                assertThrows(
                        NumberFormatException.class,
                        () -> candidate.open(
                                candidateConf,
                                context,
                                collector
                        ),
                        "Expected invalid numeric value for "
                                + key
                );

            } finally {
                closeSafely(candidate);
            }
        }

        conf.put(Configs.COMMIT_FREQ_SEC, 1);
        conf.put(Configs.COMMIT_FREQ_COUNT, 0);
        conf.put(Configs.MAX_OUTSTANDING, 1);
        conf.put(Configs.LOCK_TIMEOUT, 1);

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                Configs.CLOCKS_INSYNC,
                "false"
        );

        openSpout();

        assertEquals(
                1,
                getField("commitFrequencySec")
        );

        assertEquals(
                0,
                getField("commitFrequencyCount")
        );

        assertEquals(
                1,
                getField("maxOutstanding")
        );

        assertEquals(
                1,
                getField("lockTimeoutSec")
        );

        assertEquals(
                Boolean.TRUE,
                getField("ackEnabled")
        );

        assertEquals(
                Boolean.FALSE,
                getField("clocksInSync")
        );
    }

    /**
     * TEST 6
     *
     * Equivalence classes:
     * - Retry queue empty.
     * - Retry queue containing a failed tuple.
     *
     * Checks:
     * - Failed tuples are emitted before new records.
     * - Retried tuples preserve their message IDs.
     * - Retry does not invoke reader.next().
     * - Named output stream is respected.
     * - Tuple counter is not incremented by retry.
     */
    @Test
    void testNextTupleRetriesFailedTupleBeforeReadingNewData()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        spout.withOutputStream("custom-stream");

        openSpout();

        List<Object> firstTuple =
                Arrays.<Object>asList("first", 10);

        List<Object> secondTuple =
                Arrays.<Object>asList("second", 20);

        AtomicInteger readCounter =
                new AtomicInteger(0);

        Object reader = mockReader(
                Arrays.asList(
                        firstTuple,
                        secondTuple
                ),
                readCounter
        );

        prepareReader(reader);

        spout.nextTuple();

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector).emit(
                eq("custom-stream"),
                eq(firstTuple),
                messageIdCaptor.capture()
        );

        Object firstMessageId =
                messageIdCaptor.getValue();

        assertNotNull(firstMessageId);

        assertEquals(
                1,
                readCounter.get()
        );

        spout.fail(firstMessageId);

        clearInvocations(collector);

        spout.nextTuple();

        verify(collector).emit(
                eq("custom-stream"),
                eq(firstTuple),
                same(firstMessageId)
        );

        assertEquals(
                1,
                readCounter.get(),
                "Retry must not read a new tuple"
        );

        assertEquals(
                1L,
                getField("tupleCounter")
        );

        spout.nextTuple();

        verify(collector).emit(
                eq("custom-stream"),
                eq(secondTuple),
                any()
        );

        assertEquals(
                2,
                readCounter.get()
        );

        assertEquals(
                2L,
                getField("tupleCounter")
        );
    }

    /**
     * TEST 7
     *
     * Equivalence classes:
     * - ACK mode enabled.
     * - Outstanding limit reached.
     * - Outstanding count below limit.
     *
     * Boundaries:
     * - maxOutstanding = 0.
     * - maxOutstanding = 1.
     *
     * At the limit, no tuple should be read or emitted.
     */
    @Test
    void testNextTupleOutstandingLimitBoundary()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                Configs.MAX_OUTSTANDING,
                0
        );

        openSpout();

        List<Object> tuple =
                Collections.<Object>singletonList("data");

        AtomicInteger readCounter =
                new AtomicInteger(0);

        Object reader = mockReader(
                Collections.singletonList(tuple),
                readCounter
        );

        prepareReader(reader);

        spout.nextTuple();

        assertEquals(
                0,
                readCounter.get()
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField("tupleCounter")
        );

        setField("maxOutstanding", 1);

        spout.nextTuple();

        assertEquals(
                1,
                readCounter.get()
        );

        verify(collector).emit(
                eq(tuple),
                any()
        );

        assertEquals(
                1L,
                getField("tupleCounter")
        );

        clearInvocations(collector);

        setField("maxOutstanding", 0);

        spout.nextTuple();

        assertEquals(
                1,
                readCounter.get()
        );

        verifyNoInteractions(collector);
    }

    /**
     * TEST 8
     *
     * Equivalence classes:
     * - ACK mode disabled.
     * - Reader returns valid tuples.
     * - Default output stream.
     *
     * Checks:
     * - Both tuples are emitted.
     * - Message IDs are distinct.
     * - Tuple counter increments.
     * - Inflight map is updated.
     * - Non-ACK mode increments acknowledged count.
     */
    @Test
    void testNextTupleNormalEmissionWithoutAck()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                0
        );

        conf.put(
                Configs.COMMIT_FREQ_COUNT,
                100
        );

        openSpout();

        List<Object> firstTuple =
                Arrays.<Object>asList("record-1", 1);

        List<Object> secondTuple =
                Arrays.<Object>asList("record-2", 2);

        AtomicInteger readCounter =
                new AtomicInteger(0);

        Object reader = mockReader(
                Arrays.asList(
                        firstTuple,
                        secondTuple
                ),
                readCounter
        );

        prepareReader(reader);

        spout.nextTuple();
        spout.nextTuple();

        ArgumentCaptor<Object> ids =
                ArgumentCaptor.forClass(Object.class);

        verify(collector).emit(
                eq(firstTuple),
                ids.capture()
        );

        verify(collector).emit(
                eq(secondTuple),
                ids.capture()
        );

        List<Object> capturedIds =
                ids.getAllValues();

        assertEquals(
                2,
                capturedIds.size()
        );

        assertNotNull(capturedIds.get(0));
        assertNotNull(capturedIds.get(1));

        assertNotSame(
                capturedIds.get(0),
                capturedIds.get(1)
        );

        assertEquals(
                2L,
                getField("tupleCounter")
        );

        assertEquals(
                2,
                ((Map<?, ?>) getField("inflight")).size()
        );

        assertEquals(
                2,
                getField("acksSinceLastCommit")
        );

        assertEquals(
                2,
                readCounter.get()
        );

        verify(
                collector,
                times(2)
        ).emit(
                anyList(),
                any()
        );
    }

    /**
     * TEST 9
     *
     * Equivalence classes:
     * - Reader returns a valid tuple.
     * - Reader reaches EOF.
     * - fileReadCompletely is false.
     * - fileReadCompletely is true.
     *
     * In ACK mode, the spout must wait for outstanding
     * acknowledgements before completing the file.
     *
     * Boundary:
     * - Last valid tuple followed by null.
     */
    @Test
    void testNextTupleEndOfFileWaitsForAcknowledgements()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                Configs.MAX_OUTSTANDING,
                100
        );

        openSpout();

        List<Object> tuple =
                Collections.<Object>singletonList(
                        "last-record"
                );

        AtomicInteger readCounter =
                new AtomicInteger(0);

        Object reader = mockReader(
                Collections.singletonList(tuple),
                readCounter
        );

        prepareReader(reader);

        spout.nextTuple();

        verify(collector).emit(
                eq(tuple),
                any()
        );

        assertEquals(
                Boolean.FALSE,
                getField("fileReadCompletely")
        );

        assertEquals(
                1,
                readCounter.get()
        );

        spout.nextTuple();

        assertEquals(
                Boolean.TRUE,
                getField("fileReadCompletely")
        );

        assertSame(
                reader,
                getField("reader")
        );

        assertEquals(
                2,
                readCounter.get()
        );

        clearInvocations(collector);

        spout.nextTuple();

        assertEquals(
                2,
                readCounter.get(),
                "Reader must not be called again after EOF"
        );

        verifyNoInteractions(collector);

        assertSame(
                reader,
                getField("reader")
        );

        assertEquals(
                1L,
                getField("tupleCounter")
        );
    }

    /**
     * TEST 10
     *
     * Equivalence classes:
     * - Reader throws IOException.
     * - Reader subsequently returns a valid tuple.
     *
     * Checks:
     * - IOException is handled internally.
     * - No tuple is emitted on failure.
     * - Tuple counter remains unchanged on failure.
     * - Reader remains available.
     * - A later invocation successfully emits data.
     */
    @Test
    void testNextTupleIOExceptionAndSubsequentRecovery()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                0
        );

        openSpout();

        List<Object> recoveredTuple =
                Collections.<Object>singletonList(
                        "recovered"
                );

        AtomicInteger readCounter =
                new AtomicInteger(0);

        Object reader = mockFailingReader(
                recoveredTuple,
                readCounter
        );

        prepareReader(reader);

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField("tupleCounter")
        );

        assertSame(
                reader,
                getField("reader")
        );

        assertEquals(
                Boolean.FALSE,
                getField("fileReadCompletely")
        );

        assertEquals(
                1,
                readCounter.get()
        );

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        verify(collector).emit(
                eq(recoveredTuple),
                any()
        );

        assertEquals(
                2,
                readCounter.get()
        );

        assertEquals(
                1L,
                getField("tupleCounter")
        );

        assertEquals(
                1,
                ((Map<?, ?>) getField("inflight")).size()
        );
    }
}
