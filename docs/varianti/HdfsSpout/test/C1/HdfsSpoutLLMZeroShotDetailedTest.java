// ###Test START##
package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.Config;
import org.apache.storm.hdfs.common.HdfsUtils;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.hdfs.spout.ProgressTracker;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Timer;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_04_ZeroShotDetailed, sulla variante C1.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: tolto un test con il risultato atteso sbagliato.

public class HdfsSpoutLLMZeroShotDetailedTest {

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;

    @TempDir
    java.nio.file.Path temporaryDirectory;

    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();
        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId()).thenReturn("test-spout");
    }

    @AfterEach
    void tearDown() throws Exception {
        cancelTimer(spout);
    }

    /*
     * Reflection utilities.
     *
     * FileReader, FileOffset and HdfsSpout.MessageId are
     * package-private types in org.apache.storm.hdfs.spout.
     *
     * This test class must belong to:
     *
     *     org.apache.storm.hdfs.spout.llm
     *
     * Consequently, those types cannot be referenced directly.
     *
     * Reflection and Mockito's Class-based mock creation allow
     * the tests to exercise HdfsSpout without changing its
     * implementation or package.
     */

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

    private void cancelTimer(HdfsSpout target)
            throws Exception {

        Timer timer = (Timer) getField(
                target,
                "commitTimer"
        );

        if (timer != null) {
            timer.cancel();
        }
    }

    private Class<?> fileReaderClass()
            throws ClassNotFoundException {

        return Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );
    }

    private Class<?> fileOffsetClass()
            throws ClassNotFoundException {

        return Class.forName(
                "org.apache.storm.hdfs.spout.FileOffset"
        );
    }

    private Class<?> messageIdClass()
            throws ClassNotFoundException {

        return Class.forName(
                "org.apache.storm.hdfs.spout.HdfsSpout$MessageId"
        );
    }

    /*
     * Creates a Mockito mock of the package-private FileOffset
     * type without importing or naming it in Java declarations.
     */
    private Object createMockOffset() throws Exception {

        return mock(fileOffsetClass());
    }

    /*
     * Creates a MessageId using its package-private constructor.
     */
    private Object createMessageId(
            long number,
            Path path,
            Object offset
    ) throws Exception {

        Class<?> type = messageIdClass();

        Constructor<?> constructor =
                type.getDeclaredConstructor(
                        long.class,
                        Path.class,
                        fileOffsetClass()
                );

        constructor.setAccessible(true);

        return constructor.newInstance(
                number,
                path,
                offset
        );
    }

    /*
     * Creates a mock FileReader.
     *
     * The supplied records are returned in sequence.
     * After the last record, next() returns null.
     *
     * An optional IOException can be supplied to simulate
     * a reader failure.
     */
    private Object createMockReader(
            Path path,
            Object offset,
            List<List<Object>> records,
            IOException failure,
            AtomicInteger readCount,
            AtomicInteger closeCount
    ) throws Exception {

        Class<?> type = fileReaderClass();

        AtomicInteger index = new AtomicInteger(0);

        return mock(
                type,
                invocation -> {

                    String methodName =
                            invocation.getMethod().getName();

                    switch (methodName) {

                        case "next":

                            readCount.incrementAndGet();

                            if (failure != null) {
                                throw failure;
                            }

                            int position =
                                    index.getAndIncrement();

                            if (position < records.size()) {
                                return records.get(position);
                            }

                            return null;

                        case "getFilePath":
                            return path;

                        case "getFileOffset":
                            return offset;

                        case "close":
                            closeCount.incrementAndGet();
                            return null;

                        case "toString":
                            return "MockFileReader";

                        default:
                            return RETURNS_DEFAULTS.answer(
                                    invocation
                            );
                    }
                }
        );
    }

    private Object createMockReader(
            Path path,
            Object offset,
            List<List<Object>> records
    ) throws Exception {

        return createMockReader(
                path,
                offset,
                records,
                null,
                new AtomicInteger(),
                new AtomicInteger()
        );
    }

    private Map<String, Object> validConfiguration() {

        Map<String, Object> conf = new HashMap<>();

        conf.put(
                "hdfsspout.hdfs",
                "file:///"
        );

        conf.put(
                "hdfsspout.reader.type",
                "text"
        );

        conf.put(
                "hdfsspout.source.dir",
                temporaryDirectory.resolve(
                        "source"
                ).toString()
        );

        conf.put(
                "hdfsspout.archive.dir",
                temporaryDirectory.resolve(
                        "archive"
                ).toString()
        );

        conf.put(
                "hdfsspout.badfiles.dir",
                temporaryDirectory.resolve(
                        "bad"
                ).toString()
        );

        conf.put(
                "hdfsspout.lock.dir",
                temporaryDirectory.resolve(
                        "locks"
                ).toString()
        );

        return conf;
    }

    /*
     * Initializes the private state needed to test nextTuple()
     * independently of the filesystem initialization in open().
     */
    private void prepareForNextTuple(
            Object reader,
            boolean ackEnabled
    ) throws Exception {

        setField(
                spout,
                "reader",
                reader
        );

        setField(
                spout,
                "collector",
                collector
        );

        setField(
                spout,
                "tracker",
                new ProgressTracker()
        );

        setField(
                spout,
                "ackEnabled",
                ackEnabled
        );

        setField(
                spout,
                "fileReadCompletely",
                false
        );

        setField(
                spout,
                "tupleCounter",
                0L
        );

        setField(
                spout,
                "acksSinceLastCommit",
                0
        );

        setField(
                spout,
                "spoutId",
                "test-spout"
        );

        setField(
                spout,
                "commitFrequencyCount",
                Integer.MAX_VALUE
        );

        setField(
                spout,
                "commitFrequencySec",
                0
        );

        setField(
                spout,
                "maxOutstanding",
                100
        );
    }

    /*
     * ==========================================================
     * TEST 1
     * ==========================================================
     *
     * Method: open()
     *
     * Equivalence classes:
     * - null configuration
     * - empty configuration
     * - missing mandatory HDFS URI
     *
     * Expected behavior:
     * - null configuration causes NullPointerException
     * - missing HDFS URI causes IllegalStateException
     */
    @Test
    void testOpenNullEmptyAndMissingHdfsUri() {

        assertThrows(
                NullPointerException.class,
                () -> spout.open(
                        null,
                        context,
                        collector
                )
        );

        IllegalStateException emptyException =
                assertThrows(
                        IllegalStateException.class,
                        () -> spout.open(
                                Collections.emptyMap(),
                                context,
                                collector
                        )
                );

        assertTrue(
                emptyException.getMessage().contains(
                        "HDFS Uri not set"
                )
        );

        Map<String, Object> conf =
                validConfiguration();

        conf.remove("hdfsspout.hdfs");

        IllegalStateException missingException =
                assertThrows(
                        IllegalStateException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertTrue(
                missingException.getMessage().contains(
                        "HDFS Uri not set"
                )
        );
    }

    /*
     * ==========================================================
     * TEST 2
     * ==========================================================
     *
     * Method: open()
     *
     * Equivalence class:
     * - valid configuration containing all mandatory settings
     *
     * Verifies:
     * - successful initialization
     * - collector assignment
     * - configuration assignment
     * - component ID
     * - reader type
     * - HDFS initialization
     * - tracker initialization
     * - timer initialization
     * - directory creation
     * - default ACK behavior
     */
    @Test
    void testOpenValidConfigurationAndDefaults()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        assertDoesNotThrow(
                () -> spout.open(
                        conf,
                        context,
                        collector
                )
        );

        assertSame(
                collector,
                spout.getCollector()
        );

        assertSame(
                conf,
                getField(spout, "conf")
        );

        assertEquals(
                "test-spout",
                getField(spout, "spoutId")
        );

        assertEquals(
                "text",
                getField(spout, "readerType")
        );

        assertEquals(
                "file:///",
                getField(spout, "hdfsUri")
        );

        assertNotNull(
                getField(spout, "hdfs")
        );

        assertNotNull(
                getField(spout, "tracker")
        );

        assertNotNull(
                getField(spout, "commitTimer")
        );

        assertEquals(
                new Path(
                        (String) conf.get(
                                "hdfsspout.lock.dir"
                        )
                ),
                spout.getLockDirPath()
        );

        assertTrue(
                (Boolean) getField(
                        spout,
                        "ackEnabled"
                )
        );

        assertTrue(
                (Boolean) getField(
                        spout,
                        "clocksInSync"
                )
        );

        assertEquals(
                ".ignore",
                getField(spout, "ignoreSuffix")
        );

        assertTrue(
                Files.isDirectory(
                        temporaryDirectory.resolve(
                                "archive"
                        )
                )
        );

        assertTrue(
                Files.isDirectory(
                        temporaryDirectory.resolve(
                                "bad"
                        )
                )
        );

        assertTrue(
                Files.isDirectory(
                        temporaryDirectory.resolve(
                                "locks"
                        )
                )
        );
    }

    /*
     * ==========================================================
     * TEST 3
     * ==========================================================
     *
     * Method: open()
     *
     * Invalid equivalence classes:
     * - nonexistent reader class
     * - missing source directory
     * - missing archive directory
     * - missing bad-files directory
     */
    @Test
    void testOpenInvalidReaderAndMissingDirectories()
            throws Exception {

        Map<String, Object> invalidReader =
                validConfiguration();

        invalidReader.put(
                "hdfsspout.reader.type",
                "non.existent.Reader"
        );

        IllegalArgumentException readerException =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> spout.open(
                                invalidReader,
                                context,
                                collector
                        )
                );

        assertTrue(
                readerException.getMessage().contains(
                        "not found in classpath"
                )
        );

        String[] requiredDirectories = {
                "hdfsspout.source.dir",
                "hdfsspout.archive.dir",
                "hdfsspout.badfiles.dir"
        };

        for (String key : requiredDirectories) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> conf =
                    validConfiguration();

            conf.remove(key);

            try {

                IllegalArgumentException exception =
                        assertThrows(
                                IllegalArgumentException.class,
                                () -> candidate.open(
                                        conf,
                                        context,
                                        collector
                                )
                        );

                assertTrue(
                        exception.getMessage().contains(key)
                );

            } finally {
                cancelTimer(candidate);
            }
        }
    }

    /*
     * ==========================================================
     * TEST 4
     * ==========================================================
     *
     * Method: open()
     *
     * Numeric boundary classes:
     * - commit.sec < 0
     * - commit.sec == 0
     * - commit.sec == 1
     * - nonnumeric commit.sec
     *
     * Additional configuration classes:
     * - zero commit count
     * - minimum positive outstanding limit
     * - zero lock timeout
     * - disabled ACK mode
     * - unsynchronized clocks
     * - custom ignore suffix
     */
    @Test
    void testOpenNumericConfigurationBoundaries()
            throws Exception {

        String commitKey =
                "hdfsspout.commit.sec";

        for (String invalidValue : Arrays.asList(
                "-1",
                "0",
                "invalid"
        )) {

            HdfsSpout candidate = new HdfsSpout();

            Map<String, Object> conf =
                    validConfiguration();

            conf.put(commitKey, invalidValue);

            try {

                assertThrows(
                        IllegalArgumentException.class,
                        () -> candidate.open(
                                conf,
                                context,
                                collector
                        )
                );

            } finally {
                cancelTimer(candidate);
            }
        }

        Map<String, Object> conf =
                validConfiguration();

        conf.put(
                "hdfsspout.commit.sec",
                "1"
        );

        conf.put(
                "hdfsspout.commit.count",
                "0"
        );

        conf.put(
                "hdfsspout.max.outstanding",
                "1"
        );

        conf.put(
                "hdfsspout.lock.timeout.sec",
                "0"
        );

        conf.put(
                "hdfsspout.clocks.insync",
                "false"
        );

        conf.put(
                "hdfsspout.ignore.suffix",
                ".skip"
        );

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                "0"
        );

        assertDoesNotThrow(
                () -> spout.open(
                        conf,
                        context,
                        collector
                )
        );

        assertEquals(
                1,
                getField(
                        spout,
                        "commitFrequencySec"
                )
        );

        assertEquals(
                0,
                getField(
                        spout,
                        "commitFrequencyCount"
                )
        );

        assertEquals(
                1,
                getField(
                        spout,
                        "maxOutstanding"
                )
        );

        assertEquals(
                0,
                getField(
                        spout,
                        "lockTimeoutSec"
                )
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "clocksInSync"
                )
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "ackEnabled"
                )
        );

        assertEquals(
                ".skip",
                getField(
                        spout,
                        "ignoreSuffix"
                )
        );
    }

    /*
     * ==========================================================
     * TEST 5
     * ==========================================================
     *
     * Method: open()
     *
     * Object-state equivalence classes:
     * - configuration supplied through setters
     * - configuration supplied through the map
     *
     * Parameter equivalence classes:
     * - null context
     * - null collector
     * - valid context and collector
     *
     * Setter values must take precedence over map values.
     */
    @Test
    void testOpenSetterPrecedenceAndNullParameters()
            throws Exception {

        Map<String, Object> conf =
                validConfiguration();

        String source =
                temporaryDirectory.resolve(
                        "setter-source"
                ).toString();

        String archive =
                temporaryDirectory.resolve(
                        "setter-archive"
                ).toString();

        String bad =
                temporaryDirectory.resolve(
                        "setter-bad"
                ).toString();

        String locks =
                temporaryDirectory.resolve(
                        "setter-locks"
                ).toString();

        spout.setHdfsUri("file:///")
                .setReaderType("text")
                .setSourceDir(source)
                .setArchiveDir(archive)
                .setBadFilesDir(bad)
                .setLockDir(locks);

        assertDoesNotThrow(
                () -> spout.open(
                        conf,
                        context,
                        collector
                )
        );

        assertEquals(
                new Path(source),
                getField(
                        spout,
                        "sourceDirPath"
                )
        );

        assertEquals(
                new Path(archive),
                getField(
                        spout,
                        "archiveDirPath"
                )
        );

        assertEquals(
                new Path(bad),
                getField(
                        spout,
                        "badFilesDirPath"
                )
        );

        assertEquals(
                new Path(locks),
                spout.getLockDirPath()
        );

        HdfsSpout nullContextSpout =
                new HdfsSpout();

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

        HdfsSpout nullCollectorSpout =
                new HdfsSpout();

        try {

            assertDoesNotThrow(
                    () -> nullCollectorSpout.open(
                            validConfiguration(),
                            context,
                            null
                    )
            );

            assertNull(
                    nullCollectorSpout.getCollector()
            );

        } finally {
            cancelTimer(nullCollectorSpout);
        }
    }

    /*
     * ==========================================================
     * TEST 6
     * ==========================================================
     *
     * Method: nextTuple()
     *
     * Equivalence class:
     * - retry queue contains a failed tuple
     *
     * Expected behavior:
     * - retry has priority over new input
     * - failed tuple is re-emitted
     * - retry queue becomes empty
     * - inflight map is updated
     * - reader is not accessed
     */
    @Test
    void testNextTupleRetriesFailedTupleFirst()
            throws Exception {

        Object offset =
                createMockOffset();

        Path path = new Path(
                "/source/failed.txt.inprogress"
        );

        AtomicInteger readCount =
                new AtomicInteger();

        AtomicInteger closeCount =
                new AtomicInteger();

        Object reader = createMockReader(
                path,
                offset,
                Collections.emptyList(),
                null,
                readCount,
                closeCount
        );

        prepareForNextTuple(
                reader,
                true
        );

        List<Object> failedTuple =
                Arrays.asList(
                        "failed-record",
                        42
                );

        Object messageId = createMessageId(
                1L,
                path,
                offset
        );

        LinkedBlockingQueue<Object> retryQueue =
                new LinkedBlockingQueue<>();

        retryQueue.add(
                HdfsUtils.Pair.of(
                        messageId,
                        failedTuple
                )
        );

        setField(
                spout,
                "retryList",
                retryQueue
        );

        spout.nextTuple();

        verify(
                collector,
                times(1)
        ).emit(
                eq(failedTuple),
                eq(messageId)
        );

        assertEquals(
                0,
                readCount.get(),
                "Retry must not read a new record"
        );

        assertTrue(
                retryQueue.isEmpty(),
                "Retry queue must be empty"
        );

        Map<?, ?> inflight =
                (Map<?, ?>) getField(
                        spout,
                        "inflight"
                );

        assertEquals(
                1,
                inflight.size()
        );

        assertEquals(
                failedTuple,
                inflight.get(messageId)
        );

        assertEquals(
                0L,
                getField(
                        spout,
                        "tupleCounter"
                ),
                "Retry must not increment tupleCounter"
        );
    }

    /*
     * ==========================================================
     * TEST 7
     * ==========================================================
     *
     * Method: nextTuple()
     *
     * Boundary classes:
     * - maxOutstanding < 0
     * - maxOutstanding == 0
     * - maxOutstanding == 1
     *
     * State classes:
     * - ACK enabled
     * - tracker size equal to the limit
     * - tracker size below the limit
     *
     * Expected behavior:
     * - no reading when the limit is reached
     * - reading allowed below the limit
     */
    @Test
    void testNextTupleOutstandingLimitBoundaries()
            throws Exception {

        Object offset =
                createMockOffset();

        Path path = new Path(
                "/source/data.txt.inprogress"
        );

        AtomicInteger readCount =
                new AtomicInteger();

        AtomicInteger closeCount =
                new AtomicInteger();

        List<Object> tuple =
                Collections.singletonList(
                        "record"
                );

        Object reader = createMockReader(
                path,
                offset,
                Collections.singletonList(tuple),
                null,
                readCount,
                closeCount
        );

        prepareForNextTuple(
                reader,
                true
        );

        ProgressTracker tracker =
                (ProgressTracker) getField(
                        spout,
                        "tracker"
                );

        assertEquals(
                0,
                tracker.size()
        );

        /*
         * Boundary: limit == 0.
         */
        setField(
                spout,
                "maxOutstanding",
                0
        );

        spout.nextTuple();

        assertEquals(
                0,
                readCount.get()
        );

        verifyNoInteractions(collector);

        /*
         * Boundary: negative limit.
         */
        setField(
                spout,
                "maxOutstanding",
                -1
        );

        spout.nextTuple();

        assertEquals(
                0,
                readCount.get()
        );

        verifyNoInteractions(collector);

        /*
         * Boundary: first positive limit.
         *
         * tracker.size() == 0
         * maxOutstanding == 1
         *
         * Therefore reading is permitted.
         */
        setField(
                spout,
                "maxOutstanding",
                1
        );

        spout.nextTuple();

        assertEquals(
                1,
                readCount.get()
        );

        verify(
                collector,
                times(1)
        ).emit(
                eq(tuple),
                any()
        );

        assertEquals(
                1L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );
    }

    /*
     * ==========================================================
     * TEST 8
     * ==========================================================
     *
     * Method: nextTuple()
     *
     * Normal behavior:
     * - reader returns a non-null tuple
     * - ACK mode disabled
     * - default output stream
     * - custom output stream
     *
     * Expected behavior:
     * - one tuple emitted per invocation
     * - tuple counter increments
     * - inflight map stores emitted tuples
     * - non-ACK mode increments the implicit ACK counter
     */
    @Test
    void testNextTupleNormalEmissionAndNamedStream()
            throws Exception {

        Object offset =
                createMockOffset();

        Path path = new Path(
                "/source/data.txt.inprogress"
        );

        List<Object> firstTuple =
                Arrays.asList(
                        "first",
                        1
                );

        List<Object> secondTuple =
                Arrays.asList(
                        "second",
                        2
                );

        AtomicInteger readCount =
                new AtomicInteger();

        AtomicInteger closeCount =
                new AtomicInteger();

        Object reader = createMockReader(
                path,
                offset,
                Arrays.asList(
                        firstTuple,
                        secondTuple
                ),
                null,
                readCount,
                closeCount
        );

        prepareForNextTuple(
                reader,
                false
        );

        /*
         * First invocation: default stream.
         */
        spout.nextTuple();

        verify(
                collector,
                times(1)
        ).emit(
                eq(firstTuple),
                any()
        );

        assertEquals(
                1,
                readCount.get()
        );

        assertEquals(
                1L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        assertEquals(
                1,
                getField(
                        spout,
                        "acksSinceLastCommit"
                )
        );

        Map<?, ?> inflight =
                (Map<?, ?>) getField(
                        spout,
                        "inflight"
                );

        assertEquals(
                1,
                inflight.size()
        );

        /*
         * Second invocation: named stream.
         */
        spout.withOutputStream(
                "custom-stream"
        );

        spout.nextTuple();

        verify(
                collector,
                times(1)
        ).emit(
                eq("custom-stream"),
                eq(secondTuple),
                any()
        );

        assertEquals(
                2,
                readCount.get()
        );

        assertEquals(
                2L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        assertEquals(
                2,
                getField(
                        spout,
                        "acksSinceLastCommit"
                )
        );

        assertEquals(
                2,
                inflight.size()
        );

        assertFalse(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );
    }

    /*
     * ==========================================================
     * TEST 9
     * ==========================================================
     *
     * Method: nextTuple()
     *
     * Error equivalence class:
     * - FileReader.next() throws IOException
     *
     * Expected behavior:
     * - exception is caught internally
     * - no tuple is emitted
     * - tuple counter remains unchanged
     * - ACK counter remains unchanged
     * - reader remains assigned
     * - file is not marked completely read
     */
    @Test
    void testNextTupleIOExceptionHandling()
            throws Exception {

        Object offset =
                createMockOffset();

        Path path = new Path(
                "/source/error.txt.inprogress"
        );

        AtomicInteger readCount =
                new AtomicInteger();

        AtomicInteger closeCount =
                new AtomicInteger();

        Object reader = createMockReader(
                path,
                offset,
                Collections.emptyList(),
                new IOException(
                        "Simulated read failure"
                ),
                readCount,
                closeCount
        );

        prepareForNextTuple(
                reader,
                false
        );

        assertDoesNotThrow(
                () -> spout.nextTuple()
        );

        assertEquals(
                1,
                readCount.get()
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        assertEquals(
                0,
                getField(
                        spout,
                        "acksSinceLastCommit"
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

        assertFalse(
                (Boolean) getField(
                        spout,
                        "fileReadCompletely"
                )
        );

        assertSame(
                reader,
                getField(
                        spout,
                        "reader"
                )
        );

        assertEquals(
                0,
                closeCount.get()
        );
    }
}
// ###Test END##
