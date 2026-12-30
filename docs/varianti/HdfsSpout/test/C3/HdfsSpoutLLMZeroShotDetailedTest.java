// ###Test START##
package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.Config;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Timer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_04_ZeroShotDetailed, sulla variante C3.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: aggiunto un import, nome della cartella dei lock da .locks a .lock.

/**
 * JUnit 5 tests for HdfsSpout.open() and HdfsSpout.nextTuple().
 *
 * Corrections:
 *
 * 1. Each independent open() validation scenario uses a fresh
 *    HdfsSpout instance. This prevents configuration fields
 *    modified by a failed open() call from affecting later cases.
 *
 * 2. Hadoop Path.toUri() may return a URI without a scheme.
 *    Local directory assertions therefore use Path.toString()
 *    instead of Paths.get(Path.toUri()).
 *
 * 3. FileReader and FileOffset are package-private classes.
 *    Reflection and Mockito are used to avoid referencing
 *    these types directly.
 *
 * Equivalence classes:
 *
 * open():
 * - Null, empty, incomplete and valid configurations.
 * - Missing, valid and explicitly configured HDFS URI.
 * - Missing, valid and invalid reader types.
 * - Missing, existing and invalid directories.
 * - ACK enabled and disabled.
 * - Zero, negative, positive and malformed numeric settings.
 * - Valid and null topology context.
 *
 * nextTuple():
 * - Active and completed reader.
 * - Available tuple and end-of-file.
 * - IOException during reading.
 * - Empty and nonempty retry queue.
 * - ACK enabled and disabled.
 * - Outstanding limit reached and not reached.
 * - Default and named output streams.
 */
public class HdfsSpoutLLMZeroShotDetailedTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;

    private static final String SOURCE_DIR = "source";
    private static final String ARCHIVE_DIR = "archive";
    private static final String BAD_DIR = "bad";
    private static final String LOCK_DIR = "locks";

    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId())
                .thenReturn("test-hdfs-spout");
    }

    @AfterEach
    void tearDown() throws Exception {
        cancelTimer(spout);
    }

    private void cancelTimer(HdfsSpout candidate)
            throws Exception {

        Timer timer =
                (Timer) getField(candidate, "commitTimer");

        if (timer != null) {
            timer.cancel();
        }
    }

    private Field findField(Class<?> type, String name)
            throws NoSuchFieldException {

        Class<?> current = type;

        while (current != null) {
            try {
                return current.getDeclaredField(name);
            } catch (NoSuchFieldException ignored) {
                current = current.getSuperclass();
            }
        }

        throw new NoSuchFieldException(name);
    }

    private Object getField(Object target, String name)
            throws Exception {

        Field field = findField(target.getClass(), name);
        field.setAccessible(true);

        return field.get(target);
    }

    private void setField(
            Object target,
            String name,
            Object value
    ) throws Exception {

        Field field = findField(target.getClass(), name);
        field.setAccessible(true);

        field.set(target, value);
    }

    /**
     * Creates a Mockito mock of the package-private FileReader.
     *
     * Reflection avoids compile-time references to FileReader
     * and FileOffset.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object createReaderMock(
            List<Object> tuple,
            IOException failure
    ) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        Class<?> offsetClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileOffset"
        );

        Object offset = Mockito.mock((Class) offsetClass);

        Path path = new Path(
                tempDir.resolve("input.txt.inprogress").toString()
        );

        org.mockito.stubbing.Answer<Object> answer =
                invocation -> {

                    String methodName =
                            invocation.getMethod().getName();

                    if ("next".equals(methodName)) {

                        if (failure != null) {
                            throw failure;
                        }

                        return tuple;
                    }

                    if ("getFilePath".equals(methodName)) {
                        return path;
                    }

                    if ("getFileOffset".equals(methodName)) {
                        return offset;
                    }

                    return org.mockito.Answers.RETURNS_DEFAULTS
                            .answer(invocation);
                };

        return Mockito.mock(
                (Class) readerClass,
                answer
        );
    }

    private Object installReader(List<Object> tuple)
            throws Exception {

        Object reader = createReaderMock(tuple, null);

        setField(spout, "reader", reader);
        setField(spout, "fileReadCompletely", false);

        return reader;
    }

    private Object installFailingReader(IOException failure)
            throws Exception {

        Object reader = createReaderMock(null, failure);

        setField(spout, "reader", reader);
        setField(spout, "fileReadCompletely", false);

        return reader;
    }

    /**
     * Counts method invocations without directly accessing
     * package-private FileReader methods.
     */
    private long invocationCount(
            Object mock,
            String methodName
    ) {

        return Mockito.mockingDetails(mock)
                .getInvocations()
                .stream()
                .filter(invocation ->
                        invocation.getMethod()
                                .getName()
                                .equals(methodName)
                )
                .count();
    }

    private Map<String, Object> validConfiguration() {

        Map<String, Object> conf = new HashMap<>();

        conf.put("hdfsspout.hdfs", "file:///");
        conf.put("hdfsspout.reader.type", "text");

        conf.put(
                "hdfsspout.source.dir",
                tempDir.resolve(SOURCE_DIR).toString()
        );

        conf.put(
                "hdfsspout.archive.dir",
                tempDir.resolve(ARCHIVE_DIR).toString()
        );

        conf.put(
                "hdfsspout.badfiles.dir",
                tempDir.resolve(BAD_DIR).toString()
        );

        conf.put(
                "hdfsspout.lock.dir",
                tempDir.resolve(LOCK_DIR).toString()
        );

        return conf;
    }

    private void openWithConfiguration(
            Map<String, Object> conf
    ) throws IOException {

        Files.createDirectories(
                tempDir.resolve(SOURCE_DIR)
        );

        spout.open(conf, context, collector);
    }

    /**
     * Test 1: Null, empty and incomplete configurations.
     *
     * Expected:
     * - Null configuration throws NullPointerException.
     * - Missing HDFS URI throws IllegalStateException.
     */
    @Test
    void testOpenWithNullEmptyAndMissingHdfsUri()
            throws Exception {

        assertThrows(
                NullPointerException.class,
                () -> spout.open(null, context, collector)
        );

        HdfsSpout emptySpout = new HdfsSpout();

        try {
            IllegalStateException exception =
                    assertThrows(
                            IllegalStateException.class,
                            () -> emptySpout.open(
                                    Collections.emptyMap(),
                                    context,
                                    collector
                            )
                    );

            assertTrue(
                    exception.getMessage()
                            .contains("HDFS Uri not set")
            );
        } finally {
            cancelTimer(emptySpout);
        }

        // Use a fresh instance for this independent scenario.
        HdfsSpout missingUriSpout = new HdfsSpout();

        Map<String, Object> conf = validConfiguration();
        conf.remove("hdfsspout.hdfs");

        try {
            IllegalStateException exception =
                    assertThrows(
                            IllegalStateException.class,
                            () -> missingUriSpout.open(
                                    conf,
                                    context,
                                    collector
                            )
                    );

            assertTrue(
                    exception.getMessage()
                            .contains("HDFS Uri not set")
            );
        } finally {
            cancelTimer(missingUriSpout);
        }
    }

    /**
     * Test 2: Reader and directory validation.
     *
     * Equivalence classes:
     * - Missing reader type.
     * - Invalid reader type.
     * - Missing required directories.
     * - Regular file used as a directory.
     *
     * Each case uses a separate HdfsSpout instance because
     * open() mutates configuration fields before validation
     * finishes.
     */
    @Test
    void testOpenReaderAndDirectoryValidation()
            throws Exception {

        // Case 1: Missing reader type.
        HdfsSpout missingReaderSpout = new HdfsSpout();

        Map<String, Object> missingReader =
                validConfiguration();

        missingReader.remove("hdfsspout.reader.type");

        try {
            assertThrows(
                    NullPointerException.class,
                    () -> missingReaderSpout.open(
                            missingReader,
                            context,
                            collector
                    )
            );
        } finally {
            cancelTimer(missingReaderSpout);
        }

        // Case 2: Invalid reader implementation.
        HdfsSpout invalidReaderSpout = new HdfsSpout();

        Map<String, Object> invalidReader =
                validConfiguration();

        invalidReader.put(
                "hdfsspout.reader.type",
                "non.existent.ReaderImplementation"
        );

        try {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> invalidReaderSpout.open(
                            invalidReader,
                            context,
                            collector
                    )
            );
        } finally {
            cancelTimer(invalidReaderSpout);
        }

        // Case 3: Missing required directories.
        for (String requiredKey : Arrays.asList(
                "hdfsspout.source.dir",
                "hdfsspout.archive.dir",
                "hdfsspout.badfiles.dir")) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> conf =
                    validConfiguration();

            conf.remove(requiredKey);

            try {
                IllegalStateException exception =
                        assertThrows(
                                IllegalStateException.class,
                                () -> candidate.open(
                                        conf,
                                        context,
                                        collector
                                ),
                                "Missing directory setting: "
                                        + requiredKey
                        );

                assertTrue(
                        exception.getMessage()
                                .contains(requiredKey)
                );
            } finally {
                cancelTimer(candidate);
            }
        }

        // Case 4: Archive directory is a regular file.
        java.nio.file.Path regularFile =
                tempDir.resolve("not-a-directory");

        Files.write(
                regularFile,
                new byte[]{1, 2, 3}
        );

        Map<String, Object> invalidArchive =
                validConfiguration();

        invalidArchive.put(
                "hdfsspout.archive.dir",
                regularFile.toString()
        );

        // Important: Do not reuse invalidReaderSpout.
        // Its readerType field contains the invalid class name
        // from the earlier failed open() call.
        HdfsSpout invalidArchiveSpout = new HdfsSpout();

        try {
            IllegalStateException exception =
                    assertThrows(
                            IllegalStateException.class,
                            () -> invalidArchiveSpout.open(
                                    invalidArchive,
                                    context,
                                    collector
                            )
                    );

            assertTrue(
                    exception.getMessage()
                            .contains("directory is a file")
            );
        } finally {
            cancelTimer(invalidArchiveSpout);
        }
    }

    /**
     * Test 3: Successful initialization.
     *
     * Equivalence classes:
     * - Valid configuration.
     * - Explicit HDFS URI.
     * - ACK disabled.
     * - Positive numeric settings.
     * - Custom ignore suffix.
     * - Unsynchronized clocks.
     * - Default lock directory.
     *
     * Hadoop Path.toUri() can produce a URI without a scheme.
     * Local filesystem assertions therefore use toString().
     */
    @Test
    void testOpenSuccessfulInitializationAndOverrides()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.remove("hdfsspout.hdfs");
        conf.remove("hdfsspout.lock.dir");

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);
        conf.put("hdfsspout.commit.count", 1);
        conf.put("hdfsspout.commit.sec", 1);
        conf.put("hdfsspout.max.outstanding", 1);
        conf.put("hdfsspout.lock.timeout.sec", 1);
        conf.put("hdfsspout.clocks.insync", false);
        conf.put("hdfsspout.ignore.suffix", ".skip");

        spout.setHdfsUri("file:///");

        openWithConfiguration(conf);

        assertSame(
                collector,
                spout.getCollector()
        );

        assertSame(
                conf,
                getField(spout, "conf")
        );

        assertEquals(
                "test-hdfs-spout",
                getField(spout, "spoutId")
        );

        assertNotNull(getField(spout, "tracker"));
        assertNotNull(getField(spout, "hdfs"));
        assertNotNull(getField(spout, "commitTimer"));

        assertFalse(
                (Boolean) getField(spout, "ackEnabled")
        );

        assertFalse(
                (Boolean) getField(spout, "clocksInSync")
        );

        assertEquals(
                1,
                getField(spout, "commitFrequencyCount")
        );

        assertEquals(
                1,
                getField(spout, "commitFrequencySec")
        );

        assertEquals(
                1,
                getField(spout, "maxOutstanding")
        );

        assertEquals(
                1,
                getField(spout, "lockTimeoutSec")
        );

        assertEquals(
                ".skip",
                getField(spout, "ignoreSuffix")
        );

        assertEquals(
                new Path(
                        tempDir.resolve(SOURCE_DIR).toString()
                ),
                getField(spout, "sourceDirPath")
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve(ARCHIVE_DIR)
                )
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve(BAD_DIR)
                )
        );

        Path lockDirPath = spout.getLockDirPath();

        assertNotNull(lockDirPath);

        // Corrected: use the path string instead of its URI.
        assertTrue(
                Files.isDirectory(
                        java.nio.file.Paths.get(
                                lockDirPath.toString()
                        )
                )
        );

        // Verify the default lock directory is under source.
        assertEquals(
                new Path(
                        tempDir.resolve(SOURCE_DIR)
                                .resolve(".lock")
                                .toString()
                ),
                lockDirPath
        );
    }

    /**
     * Test 4: Numeric configuration boundaries.
     *
     * Equivalence classes:
     * - Commit interval = 0.
     * - Commit interval = -1.
     * - Malformed integer values.
     * - Null topology context.
     */
    @Test
    void testOpenInvalidNumericSettingsAndNullContext()
            throws Exception {

        for (int seconds : new int[]{0, -1}) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> conf =
                    validConfiguration();

            conf.put(
                    "hdfsspout.commit.sec",
                    seconds
            );

            try {
                IllegalStateException exception =
                        assertThrows(
                                IllegalStateException.class,
                                () -> candidate.open(
                                        conf,
                                        context,
                                        collector
                                )
                        );

                assertTrue(
                        exception.getMessage()
                                .contains(
                                        "hdfsspout.commit.sec"
                                )
                );
            } finally {
                cancelTimer(candidate);
            }
        }

        String[] invalidKeys = {
                "hdfsspout.commit.sec",
                "hdfsspout.commit.count",
                "hdfsspout.max.outstanding",
                "hdfsspout.lock.timeout.sec",
                Config.TOPOLOGY_ACKER_EXECUTORS
        };

        for (String key : invalidKeys) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> conf =
                    validConfiguration();

            conf.put(key, "not-an-integer");

            try {
                assertThrows(
                        NumberFormatException.class,
                        () -> candidate.open(
                                conf,
                                context,
                                collector
                        ),
                        "Malformed integer must be rejected: "
                                + key
                );
            } finally {
                cancelTimer(candidate);
            }
        }

        HdfsSpout nullContextSpout = new HdfsSpout();

        try {
            assertThrows(
                    NullPointerException.class,
                    () -> nullContextSpout.open(
                            validConfiguration(),
                            null,
                            collector
                    )
            );
        } finally {
            cancelTimer(nullContextSpout);
        }
    }

    /**
     * Test 5: Normal tuple emission with ACK enabled.
     *
     * Expected:
     * - One tuple is read.
     * - One tuple is emitted.
     * - Tuple counter increments.
     * - Tuple is tracked as inflight.
     */
    @Test
    void testNextTupleEmitsAndTracksTupleWithAckEnabled()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);
        conf.put("hdfsspout.commit.sec", 1);
        conf.put("hdfsspout.max.outstanding", 10);

        openWithConfiguration(conf);

        List<Object> tuple =
                Arrays.<Object>asList("record-1", 100);

        Object reader = installReader(tuple);

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verify(collector, times(1)).emit(
                eq(tuple),
                any()
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        Map<?, ?> inflight =
                (Map<?, ?>) getField(
                        spout,
                        "inflight"
                );

        assertEquals(1, inflight.size());

        assertTrue(
                inflight.containsValue(tuple)
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );
    }

    /**
     * Test 6: ACK disabled and named output stream.
     *
     * Boundary:
     * - maxOutstanding = 0.
     *
     * Expected:
     * - ACK backpressure is bypassed.
     * - Tuple is emitted on the named stream.
     * - ACK counter increments.
     */
    @Test
    void testNextTupleWithAckDisabledAndNamedStream()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);
        conf.put("hdfsspout.max.outstanding", 0);
        conf.put("hdfsspout.commit.sec", 1);

        spout.withOutputStream("custom-stream");

        openWithConfiguration(conf);

        List<Object> tuple =
                Collections.<Object>singletonList(
                        "data"
                );

        Object reader = installReader(tuple);

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verify(collector, times(1)).emit(
                eq("custom-stream"),
                eq(tuple),
                any()
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                1,
                getField(spout, "acksSinceLastCommit")
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );
    }

    /**
     * Test 7: Outstanding tuple limit.
     *
     * Boundary conditions:
     * - tracker.size() = 0, maxOutstanding = 0.
     * - tracker.size() = 0, maxOutstanding = 1.
     *
     * Expected:
     * - No reading when the limit is reached.
     * - Reading proceeds when capacity is available.
     */
    @Test
    void testNextTupleOutstandingLimitBoundary()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);
        conf.put("hdfsspout.commit.sec", 1);
        conf.put("hdfsspout.max.outstanding", 0);

        openWithConfiguration(conf);

        List<Object> tuple =
                Collections.<Object>singletonList(
                        "boundary"
                );

        Object reader = installReader(tuple);

        spout.nextTuple();

        assertEquals(
                0L,
                invocationCount(reader, "next")
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField(spout, "tupleCounter")
        );

        spout.setMaxOutstanding(1);

        spout.nextTuple();

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verify(collector, times(1)).emit(
                eq(tuple),
                any()
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );
    }

    /**
     * Test 8: Retry queue priority.
     *
     * Expected:
     * - Failed tuple is emitted again.
     * - Reader is not called again.
     * - Tuple counter does not increase during retry.
     */
    @Test
    void testNextTupleRetriesFailedTupleBeforeReading()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);
        conf.put("hdfsspout.commit.sec", 1);
        conf.put("hdfsspout.max.outstanding", 10);

        openWithConfiguration(conf);

        List<Object> tuple =
                Collections.<Object>singletonList(
                        "retry-record"
                );

        Object reader = installReader(tuple);

        spout.nextTuple();

        Map<?, ?> inflight =
                (Map<?, ?>) getField(
                        spout,
                        "inflight"
                );

        assertEquals(
                1,
                inflight.size()
        );

        Object messageId =
                inflight.keySet()
                        .iterator()
                        .next();

        spout.fail(messageId);

        Queue<?> retryQueue =
                (Queue<?>) getField(
                        spout,
                        "retryList"
                );

        assertEquals(
                1,
                retryQueue.size()
        );

        spout.nextTuple();

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verify(collector, times(2)).emit(
                eq(tuple),
                eq(messageId)
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        assertTrue(
                retryQueue.isEmpty()
        );

        assertEquals(
                1,
                inflight.size()
        );

        assertTrue(
                inflight.containsKey(messageId)
        );
    }

    /**
     * Test 9: Completed reader and end-of-file.
     *
     * Equivalence classes:
     * - fileReadCompletely = true.
     * - fileReadCompletely = false.
     * - reader.next() returns null.
     *
     * Expected:
     * - Completed reader is not read again.
     * - Null tuple marks EOF.
     * - No tuple is emitted.
     */
    @Test
    void testNextTupleCompletedFileAndEndOfFile()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);
        conf.put("hdfsspout.commit.sec", 1);

        openWithConfiguration(conf);

        Object reader = createReaderMock(
                null,
                null
        );

        setField(spout, "reader", reader);

        setField(
                spout,
                "fileReadCompletely",
                true
        );

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                0L,
                invocationCount(reader, "next")
        );

        verifyNoInteractions(collector);

        setField(
                spout,
                "fileReadCompletely",
                false
        );

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        assertTrue(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );

        assertEquals(
                0L,
                getField(spout, "tupleCounter")
        );

        verifyNoInteractions(collector);

        spout.nextTuple();

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verifyNoInteractions(collector);
    }

    /**
     * Test 10: IOException during tuple reading.
     *
     * Expected:
     * - IOException is caught internally.
     * - No tuple is emitted.
     * - Tuple counter remains unchanged.
     * - Reader is retained for another attempt.
     * - Retry queue remains empty.
     */
    @Test
    void testNextTupleHandlesIOExceptionWithoutEmitting()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);
        conf.put("hdfsspout.commit.sec", 1);

        openWithConfiguration(conf);

        Object reader = installFailingReader(
                new IOException(
                        "Simulated HDFS read failure"
                )
        );

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                1L,
                invocationCount(reader, "next")
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField(spout, "tupleCounter")
        );

        assertSame(
                reader,
                getField(spout, "reader")
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );

        Map<?, ?> inflight =
                (Map<?, ?>) getField(
                        spout,
                        "inflight"
                );

        assertTrue(
                inflight.isEmpty()
        );

        Queue<?> retryQueue =
                (Queue<?>) getField(
                        spout,
                        "retryList"
                );

        assertTrue(
                retryQueue.isEmpty()
        );
    }
}
// ###Test END##
