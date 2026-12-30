package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.mockito.Answers;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_10_ToT, sulla variante C1.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: frequenza di commit da 0 a 1.

/**
 * Comprehensive JUnit 5 tests for HdfsSpout.
 *
 * Target method signatures:
 *
 * public void open(
 *     Map<String, Object> conf,
 *     TopologyContext context,
 *     SpoutOutputCollector collector
 * )
 *
 * public void nextTuple()
 *
 * Testing perspectives:
 *
 * Expert 1: Basic functionality and initialization.
 * Expert 2: Configuration validation and boundary conditions.
 * Expert 3: Exception handling, tuple emission, and retry behavior.
 *
 * Total test methods: 10.
 *
 * IMPORTANT:
 * FileReader is package-private in org.apache.storm.hdfs.spout.
 *
 * Because this test class must belong to
 * org.apache.storm.hdfs.spout.llm, FileReader cannot be
 * imported or referenced directly.
 *
 * This implementation uses reflection to obtain the FileReader
 * class and Mockito to create mock instances dynamically.
 *
 * No direct reference to the inaccessible FileReader type
 * is required.
 */
public class HdfsSpoutLLMToTTest {

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    @TempDir
    java.nio.file.Path tempDir;

    @BeforeEach
    void setUp() {

        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId()).thenReturn("test-spout");

        conf = new HashMap<>();

        // Use the local Hadoop filesystem.
        conf.put("hdfsspout.hdfs", "file:///");

        conf.put("hdfsspout.reader.type", "text");

        conf.put(
            "hdfsspout.source.dir",
            tempDir.resolve("source").toString()
        );

        conf.put(
            "hdfsspout.archive.dir",
            tempDir.resolve("archive").toString()
        );

        conf.put(
            "hdfsspout.badfiles.dir",
            tempDir.resolve("bad").toString()
        );

        conf.put(
            "hdfsspout.lock.dir",
            tempDir.resolve("locks").toString()
        );

        spout.setCommitFrequencySec(1);
    }

    @AfterEach
    void tearDown() throws Exception {

        if (spout != null) {

            Object timer = getPrivateField("commitTimer");

            if (timer != null) {
                spout.close();
            }
        }
    }

    /**
     * Sets a private field using reflection.
     */
    private void setPrivateField(
            String fieldName,
            Object value) throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);

        field.set(spout, value);
    }

    /**
     * Reads a private field using reflection.
     */
    private Object getPrivateField(
            String fieldName) throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);

        return field.get(spout);
    }

    /**
     * Initializes the spout with the current configuration.
     */
    private void openSpout() {

        spout.open(conf, context, collector);
    }

    /**
     * Creates a Mockito mock of the package-private FileReader type.
     *
     * The FileReader class is loaded dynamically using reflection.
     *
     * This avoids importing or directly referencing FileReader,
     * which is inaccessible from the required test package.
     *
     * The supplied Answer controls the behavior of the reader.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object createMockFileReader(
            Answer<?> answer) throws Exception {

        Class<?> readerClass = Class.forName(
            "org.apache.storm.hdfs.spout.FileReader"
        );

        return mock(
            (Class) readerClass,
            (Answer) answer
        );
    }

    /**
     * Creates a mock FileReader that returns a specified tuple.
     *
     * The mock handles:
     *
     * - next()
     * - getFilePath()
     * - getFileOffset()
     * - close()
     *
     * All other methods return Mockito's default values.
     */
    private Object createTupleReader(
            Path filePath,
            List<Object> tuple,
            AtomicInteger readCounter) throws Exception {

        return createMockFileReader(invocation -> {

            String methodName =
                invocation.getMethod().getName();

            switch (methodName) {

                case "next":
                    readCounter.incrementAndGet();
                    return tuple;

                case "getFilePath":
                    return filePath;

                case "getFileOffset":
                    return null;

                case "close":
                    return null;

                default:
                    return Answers.RETURNS_DEFAULTS.answer(
                        invocation
                    );
            }
        });
    }

    /**
     * Creates a mock FileReader whose next() method
     * throws an IOException.
     */
    private Object createFailingReader(
            Path filePath,
            AtomicInteger readCounter) throws Exception {

        return createMockFileReader(invocation -> {

            String methodName =
                invocation.getMethod().getName();

            switch (methodName) {

                case "next":
                    readCounter.incrementAndGet();

                    throw new IOException(
                        "Simulated HDFS read failure"
                    );

                case "getFilePath":
                    return filePath;

                case "getFileOffset":
                    return null;

                case "close":
                    return null;

                default:
                    return Answers.RETURNS_DEFAULTS.answer(
                        invocation
                    );
            }
        });
    }

    // ============================================================
    // EXPERT 1: BASIC FUNCTIONALITY
    // ============================================================

    /**
     * TEST 1
     *
     * Method: open()
     *
     * Scenario:
     * All required configuration properties are valid.
     *
     * Expected:
     * - Initialization succeeds.
     * - The collector is stored.
     * - Required directories are created.
     * - The lock directory is configured.
     */
    @Test
    void testOpenWithValidConfiguration() {

        assertDoesNotThrow(
            () -> openSpout()
        );

        assertSame(
            collector,
            spout.getCollector(),
            "The spout must retain the provided collector"
        );

        assertNotNull(
            spout.getLockDirPath(),
            "The lock directory path must be initialized"
        );

        assertTrue(
            Files.isDirectory(
                tempDir.resolve("archive")
            ),
            "Archive directory should exist"
        );

        assertTrue(
            Files.isDirectory(
                tempDir.resolve("bad")
            ),
            "Bad-files directory should exist"
        );

        assertTrue(
            Files.isDirectory(
                tempDir.resolve("locks")
            ),
            "Lock directory should exist"
        );
    }

    /**
     * TEST 2
     *
     * Method: open()
     *
     * Scenario:
     * The HDFS URI is missing.
     *
     * Expected:
     * IllegalStateException with the appropriate message.
     */
    @Test
    void testOpenWithoutHdfsUri() throws Exception {

        conf.remove("hdfsspout.hdfs");

        IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> openSpout()
        );

        assertEquals(
            "HDFS Uri not set on spout",
            exception.getMessage()
        );

        assertNull(
            getPrivateField("hdfsUri"),
            "HDFS URI should remain unset"
        );
    }

    // ============================================================
    // EXPERT 2: CONFIGURATION EDGE CASES
    // ============================================================

    /**
     * TEST 3
     *
     * Method: open()
     *
     * Scenario:
     * The source directory configuration is missing.
     *
     * Expected:
     * IllegalArgumentException.
     */
    @Test
    void testOpenWithoutSourceDirectory() {

        conf.remove("hdfsspout.source.dir");

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> openSpout()
        );

        assertTrue(
            exception.getMessage().contains(
                "hdfsspout.source.dir setting is required"
            )
        );
    }

    /**
     * TEST 4
     *
     * Method: open()
     *
     * Scenario:
     * The archive directory configuration is missing.
     *
     * Expected:
     * IllegalArgumentException.
     */
    @Test
    void testOpenWithoutArchiveDirectory() {

        conf.remove("hdfsspout.archive.dir");

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> openSpout()
        );

        assertTrue(
            exception.getMessage().contains(
                "hdfsspout.archive.dir setting is required"
            )
        );
    }

    /**
     * TEST 5
     *
     * Method: open()
     *
     * Scenario:
     * An invalid reader implementation is configured.
     *
     * Expected:
     * IllegalArgumentException because the reader class
     * cannot be found.
     */
    @Test
    void testOpenWithInvalidReaderType() {

        conf.put(
            "hdfsspout.reader.type",
            "com.example.NonExistingReader"
        );

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> openSpout()
        );

        assertTrue(
            exception.getMessage().contains(
                "not found in classpath"
            )
        );

        assertNotNull(
            exception.getCause(),
            "The original class-loading exception should be preserved"
        );

        assertInstanceOf(
            ClassNotFoundException.class,
            exception.getCause()
        );
    }

    /**
     * TEST 6
     *
     * Method: open()
     *
     * Scenario:
     * Commit frequency in seconds is explicitly set to zero.
     *
     * Expected:
     * IllegalArgumentException.
     */
    @Test
    void testOpenWithInvalidCommitFrequency() {

        conf.put(
            "hdfsspout.commit.sec",
            0
        );

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> openSpout()
        );

        assertTrue(
            exception.getMessage().contains(
                "hdfsspout.commit.sec setting must be greater than 0"
            )
        );
    }

    /**
     * TEST 7
     *
     * Method: open()
     *
     * Scenario:
     * The maximum outstanding tuple count is not numeric.
     *
     * Expected:
     * NumberFormatException.
     */
    @Test
    void testOpenWithInvalidMaxOutstanding() {

        conf.put(
            "hdfsspout.max.outstanding",
            "invalid-number"
        );

        assertThrows(
            NumberFormatException.class,
            () -> openSpout()
        );
    }

    // ============================================================
    // EXPERT 3: NEXTTUPLE FUNCTIONALITY AND EXCEPTION HANDLING
    // ============================================================

    /**
     * TEST 8
     *
     * Method: nextTuple()
     *
     * Scenario:
     * A reader provides a valid tuple.
     *
     * Expected:
     * - The tuple is emitted.
     * - A message ID is generated.
     * - The tuple counter increases.
     * - The tuple is recorded as inflight.
     */
    @Test
    void testNextTupleEmitsValidTuple() throws Exception {

        openSpout();

        Path filePath = new Path(
            tempDir.resolve(
                "source/test.txt.inprogress"
            ).toString()
        );

        List<Object> tuple = Arrays.asList(
            "test-value",
            123
        );

        AtomicInteger readCounter = new AtomicInteger(0);

        Object reader = createTupleReader(
            filePath,
            tuple,
            readCounter
        );

        // Disable ACK mode.
        setPrivateField(
            "ackEnabled",
            false
        );

        // Inject the dynamically created FileReader mock.
        setPrivateField(
            "reader",
            reader
        );

        setPrivateField(
            "fileReadCompletely",
            false
        );

        assertDoesNotThrow(
            () -> spout.nextTuple()
        );

        assertEquals(
            1,
            readCounter.get(),
            "The reader should be invoked exactly once"
        );

        verify(
            collector,
            times(1)
        ).emit(
            eq(tuple),
            any()
        );

        long tupleCounter = (long) getPrivateField(
            "tupleCounter"
        );

        assertEquals(
            1L,
            tupleCounter,
            "Tuple counter should increase after emission"
        );

        @SuppressWarnings("unchecked")
        Map<Object, List<Object>> inflight =
            (Map<Object, List<Object>>)
                getPrivateField("inflight");

        assertEquals(
            1,
            inflight.size(),
            "The emitted tuple should be tracked as inflight"
        );

        assertTrue(
            inflight.containsValue(tuple),
            "Inflight tracking should contain the emitted tuple"
        );
    }

    /**
     * TEST 9
     *
     * Method: nextTuple()
     *
     * Scenario:
     * FileReader.next() throws IOException.
     *
     * Expected:
     * - The exception is caught internally.
     * - nextTuple() returns normally.
     * - No tuple is emitted.
     * - The tuple counter remains unchanged.
     */
    @Test
    void testNextTupleHandlesIOException() throws Exception {

        openSpout();

        Path filePath = new Path(
            tempDir.resolve(
                "source/error.txt.inprogress"
            ).toString()
        );

        AtomicInteger readCounter = new AtomicInteger(0);

        Object reader = createFailingReader(
            filePath,
            readCounter
        );

        setPrivateField(
            "reader",
            reader
        );

        setPrivateField(
            "fileReadCompletely",
            false
        );

        setPrivateField(
            "ackEnabled",
            false
        );

        assertDoesNotThrow(
            () -> spout.nextTuple(),
            "IOException should be handled internally"
        );

        assertEquals(
            1,
            readCounter.get(),
            "The reader should be invoked exactly once"
        );

        verify(
            collector,
            never()
        ).emit(
            anyList(),
            any()
        );

        long tupleCounter = (long) getPrivateField(
            "tupleCounter"
        );

        assertEquals(
            0L,
            tupleCounter,
            "No tuple should be counted after a read failure"
        );
    }

    /**
     * TEST 10
     *
     * Method: nextTuple()
     *
     * Scenario:
     * A previously emitted tuple fails and is queued for retry.
     *
     * Expected:
     * - The failed tuple is added to the retry queue.
     * - nextTuple() emits the failed tuple again.
     * - The retry queue becomes empty.
     * - The reader is not invoked again during retry.
     * - The tuple counter does not increase during retry.
     */
    @Test
    void testNextTupleRetriesFailedTuple() throws Exception {

        openSpout();

        Path filePath = new Path(
            tempDir.resolve(
                "source/retry.txt.inprogress"
            ).toString()
        );

        List<Object> tuple = Arrays.asList(
            "retry-value",
            456
        );

        AtomicInteger readCounter = new AtomicInteger(0);

        Object reader = createTupleReader(
            filePath,
            tuple,
            readCounter
        );

        // Enable ACK mode.
        setPrivateField(
            "ackEnabled",
            true
        );

        setPrivateField(
            "reader",
            reader
        );

        setPrivateField(
            "fileReadCompletely",
            false
        );

        // First emission.
        spout.nextTuple();

        verify(
            collector,
            times(1)
        ).emit(
            eq(tuple),
            any()
        );

        @SuppressWarnings("unchecked")
        Map<Object, List<Object>> inflight =
            (Map<Object, List<Object>>)
                getPrivateField("inflight");

        assertEquals(
            1,
            inflight.size(),
            "The first emission should be tracked"
        );

        // Retrieve the generated message ID.
        Object messageId =
            inflight.keySet().iterator().next();

        assertNotNull(
            messageId,
            "The generated message ID should not be null"
        );

        // Simulate a failed tuple.
        spout.fail(messageId);

        assertTrue(
            inflight.isEmpty(),
            "The failed tuple should be removed from inflight tracking"
        );

        @SuppressWarnings("unchecked")
        LinkedBlockingQueue<Object> retryQueue =
            (LinkedBlockingQueue<Object>)
                getPrivateField("retryList");

        assertEquals(
            1,
            retryQueue.size(),
            "The failed tuple should be queued for retry"
        );

        // Retry the failed tuple.
        assertDoesNotThrow(
            () -> spout.nextTuple()
        );

        // Verify that the original message ID is reused.
        verify(
            collector,
            times(2)
        ).emit(
            eq(tuple),
            same(messageId)
        );

        assertTrue(
            retryQueue.isEmpty(),
            "Retry queue should be empty after re-emission"
        );

        assertEquals(
            1,
            inflight.size(),
            "The retried tuple should return to inflight tracking"
        );

        // The retry branch must not read another record.
        assertEquals(
            1,
            readCounter.get(),
            "The reader should not be invoked during retry"
        );

        long tupleCounter = (long) getPrivateField(
            "tupleCounter"
        );

        assertEquals(
            1L,
            tupleCounter,
            "Retrying must not generate a new tuple number"
        );
    }
}
