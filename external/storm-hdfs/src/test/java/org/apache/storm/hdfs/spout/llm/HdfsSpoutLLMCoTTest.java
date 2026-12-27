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

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_09_CoT.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.
/**
 * JUnit 5 tests for HdfsSpout.open() and HdfsSpout.nextTuple().
 *
 * Package:
 * org.apache.storm.hdfs.spout.llm
 *
 * Tested methods:
 *
 * public void open(
 *     Map<String, Object> conf,
 *     TopologyContext context,
 *     SpoutOutputCollector collector
 * )
 *
 * public void nextTuple()
 *
 * FileReader and ProgressTracker are package-private classes.
 * Reflection is used to access them without importing them.
 *
 * Total test methods: 10.
 *
 * Fix:
 * ProgressTracker is initialized whenever ACK mode is enabled.
 * This prevents NullPointerException when nextTuple()
 * evaluates tracker.size().
 */
public class HdfsSpoutLLMCoTTest {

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

        conf = new HashMap<>();

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId())
                .thenReturn("test-spout");
    }

    @AfterEach
    void tearDown() {
        if (spout != null) {
            try {
                Field timerField =
                        HdfsSpout.class.getDeclaredField(
                                "commitTimer"
                        );

                timerField.setAccessible(true);

                if (timerField.get(spout) != null) {
                    spout.close();
                }

            } catch (ReflectiveOperationException e) {
                throw new AssertionError(
                        "Unable to clean up HdfsSpout",
                        e
                );
            }
        }
    }

    // ========================================================
    // HELPER METHODS
    // ========================================================

    /**
     * Configures HdfsSpout using the local Hadoop filesystem.
     *
     * This avoids requiring a running HDFS cluster.
     */
    private void configureValidSpout() {
        spout.setHdfsUri("file:///")
             .setReaderType(Configs.TEXT)
             .setSourceDir(
                     tempDir.resolve("source").toString()
             )
             .setArchiveDir(
                     tempDir.resolve("archive").toString()
             )
             .setBadFilesDir(
                     tempDir.resolve("bad").toString()
             )
             .setLockDir(
                     tempDir.resolve("locks").toString()
             )
             .withOutputFields("value");
    }

    /**
     * Sets a private field using reflection.
     */
    private void setPrivateField(
            String fieldName,
            Object value) {

        try {
            Field field =
                    HdfsSpout.class.getDeclaredField(fieldName);

            field.setAccessible(true);
            field.set(spout, value);

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to set field: " + fieldName,
                    e
            );
        }
    }

    /**
     * Retrieves a private field using reflection.
     */
    private Object getPrivateField(String fieldName) {
        try {
            Field field =
                    HdfsSpout.class.getDeclaredField(fieldName);

            field.setAccessible(true);

            return field.get(spout);

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to read field: " + fieldName,
                    e
            );
        }
    }

    /**
     * Creates a Mockito mock of the package-private FileReader.
     *
     * No direct reference to FileReader is required.
     */
    private Object createMockFileReader() {
        try {
            Class<?> readerClass = Class.forName(
                    "org.apache.storm.hdfs.spout.FileReader"
            );

            return mock(readerClass);

        } catch (ClassNotFoundException e) {
            throw new AssertionError(
                    "Unable to load FileReader class",
                    e
            );
        }
    }

    /**
     * Retrieves a method from the package-private FileReader.
     */
    private Method getReaderMethod(
            String methodName,
            Class<?>... parameterTypes) {

        try {
            Class<?> readerClass = Class.forName(
                    "org.apache.storm.hdfs.spout.FileReader"
            );

            Method method = readerClass.getDeclaredMethod(
                    methodName,
                    parameterTypes
            );

            method.setAccessible(true);

            return method;

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to access FileReader method: "
                            + methodName,
                    e
            );
        }
    }

    /**
     * Configures the next() method of a mocked FileReader.
     */
    private void stubReaderNext(
            Object reader,
            List<Object> tuple) {

        try {
            Object stubbedReader =
                    doReturn(tuple).when(reader);

            getReaderMethod("next").invoke(stubbedReader);

        } catch (InvocationTargetException e) {
            throw new AssertionError(
                    "Unable to stub FileReader.next()",
                    e.getCause()
            );

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to stub FileReader.next()",
                    e
            );
        }
    }

    /**
     * Configures FileReader.next() to throw IOException.
     */
    private void stubReaderNextIOException(
            Object reader,
            IOException exception) {

        try {
            Object stubbedReader =
                    doThrow(exception).when(reader);

            getReaderMethod("next").invoke(stubbedReader);

        } catch (InvocationTargetException e) {
            throw new AssertionError(
                    "Unable to configure IOException",
                    e.getCause()
            );

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to configure IOException",
                    e
            );
        }
    }

    /**
     * Configures FileReader.getFilePath().
     */
    private void stubReaderFilePath(
            Object reader,
            Path path) {

        try {
            Object stubbedReader =
                    doReturn(path).when(reader);

            getReaderMethod("getFilePath")
                    .invoke(stubbedReader);

        } catch (InvocationTargetException e) {
            throw new AssertionError(
                    "Unable to stub getFilePath()",
                    e.getCause()
            );

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to stub getFilePath()",
                    e
            );
        }
    }

    /**
     * Initializes the internal state needed to test
     * nextTuple() without opening HDFS.
     *
     * ProgressTracker is initialized here so that tests
     * enabling ACK mode do not encounter a null tracker.
     */
    private void prepareNextTupleTest(Object reader) {
        setPrivateField("reader", reader);
        setPrivateField("collector", collector);
        setPrivateField("ackEnabled", false);
        setPrivateField("fileReadCompletely", false);

        setPrivateField(
                "tracker",
                createProgressTracker()
        );
    }

    /**
     * Creates an instance of the package-private
     * ProgressTracker class.
     */
    private Object createProgressTracker() {
        try {
            Class<?> trackerClass = Class.forName(
                    "org.apache.storm.hdfs.spout.ProgressTracker"
            );

            Constructor<?> constructor =
                    trackerClass.getDeclaredConstructor();

            constructor.setAccessible(true);

            return constructor.newInstance();

        } catch (ReflectiveOperationException e) {
            throw new AssertionError(
                    "Unable to initialize ProgressTracker",
                    e
            );
        }
    }

    /**
     * Returns the number of calls made to FileReader.next().
     */
    private long countReaderNextInvocations(Object reader) {
        return mockingDetails(reader)
                .getInvocations()
                .stream()
                .filter(invocation ->
                        invocation.getMethod()
                                .getName()
                                .equals("next")
                )
                .count();
    }

    // ========================================================
    // TEST 1: VALID OPEN CONFIGURATION
    // ========================================================

    /**
     * Verifies that open() initializes the spout
     * with a valid configuration.
     */
    @Test
    void testOpenWithValidConfiguration() {
        // Arrange
        configureValidSpout();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);

        // Act
        assertDoesNotThrow(
                () -> spout.open(conf, context, collector)
        );

        // Assert
        assertSame(
                collector,
                spout.getCollector()
        );

        assertNotNull(
                spout.getLockDirPath()
        );

        assertEquals(
                new Path(
                        tempDir.resolve("locks").toString()
                ),
                spout.getLockDirPath()
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("archive")
                )
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("bad")
                )
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("locks")
                )
        );

        assertEquals(
                false,
                getPrivateField("ackEnabled")
        );

        verify(context).getThisTaskId();
        verify(context).getThisComponentId();
    }

    // ========================================================
    // TEST 2: MISSING HDFS URI
    // ========================================================

    /**
     * Verifies that open() throws RuntimeException
     * when the HDFS URI is missing.
     */
    @Test
    void testOpenThrowsExceptionWhenHdfsUriMissing() {
        // Arrange
        spout.setReaderType(Configs.TEXT)
             .setSourceDir("/source")
             .setArchiveDir("/archive")
             .setBadFilesDir("/bad");

        // Act
        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> spout.open(conf, context, collector)
        );

        // Assert
        assertEquals(
                "HDFS Uri not set on spout",
                exception.getMessage()
        );

        assertSame(
                collector,
                spout.getCollector()
        );
    }

    // ========================================================
    // TEST 3: INVALID READER TYPE
    // ========================================================

    /**
     * Verifies that open() rejects an invalid reader type.
     */
    @Test
    void testOpenThrowsExceptionForInvalidReaderType() {
        // Arrange
        configureValidSpout();

        spout.setReaderType(
                "invalid.nonexistent.Reader"
        );

        // Act
        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> spout.open(conf, context, collector)
        );

        // Assert
        assertTrue(
                exception.getMessage()
                        .contains("not found in classpath")
        );

        assertNotNull(
                exception.getCause()
        );

        assertInstanceOf(
                ClassNotFoundException.class,
                exception.getCause()
        );
    }

    // ========================================================
    // TEST 4: MISSING SOURCE DIRECTORY
    // ========================================================

    /**
     * Verifies that open() rejects a missing source directory.
     */
    @Test
    void testOpenThrowsExceptionWhenSourceDirMissing() {
        // Arrange
        spout.setHdfsUri("file:///")
             .setReaderType(Configs.TEXT)
             .setArchiveDir(
                     tempDir.resolve("archive").toString()
             )
             .setBadFilesDir(
                     tempDir.resolve("bad").toString()
             );

        // Act
        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> spout.open(conf, context, collector)
        );

        // Assert
        assertEquals(
                Configs.SOURCE_DIR + " setting is required",
                exception.getMessage()
        );
    }

    // ========================================================
    // TEST 5: INVALID COMMIT FREQUENCY
    // ========================================================

    /**
     * Verifies that open() rejects a commit frequency
     * that is zero or negative.
     */
    @Test
    void testOpenThrowsExceptionForInvalidCommitFrequency() {
        // Arrange
        configureValidSpout();

        conf.put(Configs.COMMIT_FREQ_SEC, 0);

        // Act
        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> spout.open(conf, context, collector)
        );

        // Assert
        assertEquals(
                Configs.COMMIT_FREQ_SEC
                        + " setting must be greater than 0",
                exception.getMessage()
        );
    }

    // ========================================================
    // TEST 6: EMIT VALID TUPLE
    // ========================================================

    /**
     * Verifies that nextTuple() emits a valid tuple.
     */
    @Test
    void testNextTupleEmitsValidTuple() {
        // Arrange
        Object reader = createMockFileReader();

        List<Object> tuple = Arrays.asList(
                "record-1",
                100
        );

        Path filePath = new Path(
                "/source/test.txt.inprogress"
        );

        stubReaderNext(reader, tuple);
        stubReaderFilePath(reader, filePath);

        prepareNextTupleTest(reader);

        // Act
        assertDoesNotThrow(spout::nextTuple);

        // Assert
        assertEquals(
                1,
                countReaderNextInvocations(reader)
        );

        verify(collector, times(1)).emit(
                eq(tuple),
                any(Object.class)
        );

        assertEquals(
                1L,
                getPrivateField("tupleCounter")
        );

        assertEquals(
                false,
                getPrivateField("fileReadCompletely")
        );
    }

    // ========================================================
    // TEST 7: RETRY FAILED TUPLE
    // ========================================================

    /**
     * Verifies that a failed tuple is placed in the retry
     * queue and re-emitted before reading another tuple.
     */
    @Test
    void testNextTupleRetriesFailedTuple() {
        // Arrange
        Object reader = createMockFileReader();

        List<Object> tuple = Arrays.asList(
                "retry-record"
        );

        Path filePath = new Path(
                "/source/retry.txt.inprogress"
        );

        stubReaderNext(reader, tuple);
        stubReaderFilePath(reader, filePath);

        prepareNextTupleTest(reader);

        setPrivateField("ackEnabled", true);
        setPrivateField(
                "maxOutstanding",
                Integer.MAX_VALUE
        );

        // ProgressTracker is initialized by prepareNextTupleTest().

        // Act: emit the original tuple
        assertDoesNotThrow(spout::nextTuple);

        @SuppressWarnings("unchecked")
        Map<Object, List<Object>> inflight =
                (Map<Object, List<Object>>)
                        getPrivateField("inflight");

        assertEquals(
                1,
                inflight.size()
        );

        Object messageId =
                inflight.keySet().iterator().next();

        // Simulate tuple failure
        spout.fail(messageId);

        assertTrue(
                inflight.isEmpty()
        );

        // Act: retry
        assertDoesNotThrow(spout::nextTuple);

        // Assert
        verify(collector, times(2)).emit(
                eq(tuple),
                eq(messageId)
        );

        assertEquals(
                1,
                countReaderNextInvocations(reader)
        );

        assertEquals(
                1L,
                getPrivateField("tupleCounter")
        );

        assertTrue(
                inflight.containsKey(messageId)
        );
    }

    // ========================================================
    // TEST 8: END OF FILE
    // ========================================================

    /**
     * Verifies that nextTuple() does not emit a tuple
     * when FileReader.next() returns null.
     *
     * ACK mode is enabled so the spout waits for
     * acknowledgments before completing the file.
     *
     * ProgressTracker is initialized to prevent the
     * NullPointerException previously encountered.
     */
    @Test
    void testNextTupleHandlesEndOfFile() {
        // Arrange
        Object reader = createMockFileReader();

        stubReaderNext(reader, null);

        prepareNextTupleTest(reader);

        setPrivateField("ackEnabled", true);

        /*
         * Explicitly verify that the tracker exists
         * before calling nextTuple().
         */
        assertNotNull(
                getPrivateField("tracker"),
                "ProgressTracker must be initialized"
        );

        /*
         * Allow the spout to enter the reading branch.
         */
        setPrivateField(
                "maxOutstanding",
                Integer.MAX_VALUE
        );

        // Act
        assertDoesNotThrow(spout::nextTuple);

        // Assert
        assertEquals(
                1,
                countReaderNextInvocations(reader)
        );

        verifyNoInteractions(collector);

        assertEquals(
                true,
                getPrivateField("fileReadCompletely")
        );

        /*
         * A second call must not read another tuple
         * because fileReadCompletely is true.
         */
        assertDoesNotThrow(spout::nextTuple);

        assertEquals(
                1,
                countReaderNextInvocations(reader)
        );
    }

    // ========================================================
    // TEST 9: IOEXCEPTION DURING READING
    // ========================================================

    /**
     * Verifies that nextTuple() catches IOException
     * and returns without emitting a tuple.
     */
    @Test
    void testNextTupleHandlesIOException() {
        // Arrange
        Object reader = createMockFileReader();

        Path filePath = new Path(
                "/source/error.txt.inprogress"
        );

        stubReaderFilePath(reader, filePath);

        stubReaderNextIOException(
                reader,
                new IOException(
                        "Simulated HDFS read failure"
                )
        );

        prepareNextTupleTest(reader);

        // Act
        assertDoesNotThrow(
                spout::nextTuple
        );

        // Assert
        assertEquals(
                1,
                countReaderNextInvocations(reader)
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getPrivateField("tupleCounter")
        );

        assertEquals(
                false,
                getPrivateField("fileReadCompletely")
        );

        assertSame(
                reader,
                getPrivateField("reader")
        );
    }

    // ========================================================
    // TEST 10: MAXIMUM OUTSTANDING TUPLES
    // ========================================================

    /**
     * Verifies that nextTuple() does not read or emit
     * another tuple when the outstanding limit is reached.
     *
     * The implementation checks:
     *
     * ackEnabled && tracker.size() >= maxOutstanding
     *
     * A limit of zero guarantees that the condition
     * is satisfied for an empty tracker.
     */
    @Test
    void testNextTupleRespectsMaxOutstandingLimit() {
        // Arrange
        Object reader = createMockFileReader();

        prepareNextTupleTest(reader);

        setPrivateField("ackEnabled", true);
        setPrivateField("maxOutstanding", 0);

        // ProgressTracker is initialized by prepareNextTupleTest().

        assertNotNull(
                getPrivateField("tracker")
        );

        // Act
        assertDoesNotThrow(spout::nextTuple);

        // Assert
        assertEquals(
                0,
                countReaderNextInvocations(reader)
        );

        verifyNoInteractions(reader);
        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getPrivateField("tupleCounter")
        );

        assertSame(
                reader,
                getPrivateField("reader")
        );
    }
}
