package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Timer;
import java.util.concurrent.BlockingQueue;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_10_ToT, sulla variante C4.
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
 * Testing strategy:
 *
 * Expert 1: Basic functionality
 * - Successful initialization through open().
 * - Successful tuple emission through nextTuple().
 *
 * Expert 2: Configuration validation
 * - Missing HDFS URI.
 * - Invalid reader type.
 * - Missing source directory.
 * - Invalid archive directory.
 * - Invalid commit frequency.
 *
 * Expert 3: Runtime behavior and exception handling
 * - Retrying failed tuples.
 * - Enforcing the maximum outstanding tuple limit.
 * - Handling IOException during tuple reading.
 *
 * Total: 10 test methods.
 *
 * Only JUnit 5 and Mockito are used as test libraries.
 *
 * FileReader is package-private in org.apache.storm.hdfs.spout.
 * Therefore, reflection is used to access it without importing
 * or referencing its type directly.
 */
public class HdfsSpoutLLMToTTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    /**
     * Initializes the objects shared by the tests.
     */
    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        conf = new HashMap<>();

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId()).thenReturn("test-spout");

        spout.setCommitFrequencySec(1);
    }

    /**
     * Releases the timer created by open(), including when
     * initialization fails after the timer has been created.
     */
    @AfterEach
    void tearDown() throws Exception {
        Field timerField =
            HdfsSpout.class.getDeclaredField("commitTimer");

        timerField.setAccessible(true);

        Timer timer = (Timer) timerField.get(spout);

        if (timer != null) {
            spout.close();
        }
    }

    /**
     * Creates a valid configuration using the local filesystem.
     */
    private void configureValidSpout() {
        spout.setHdfsUri(tempDir.toUri().toString())
             .setReaderType("text")
             .setSourceDir(tempDir.resolve("source").toString())
             .setArchiveDir(tempDir.resolve("archive").toString())
             .setBadFilesDir(tempDir.resolve("bad").toString())
             .setLockDir(tempDir.resolve("locks").toString());
    }

    /**
     * Sets a private field for controlled runtime testing.
     */
    private void setPrivateField(String fieldName, Object value)
            throws Exception {

        Field field =
            HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);
        field.set(spout, value);
    }

    /**
     * Reads a private field for state verification.
     */
    private Object getPrivateField(String fieldName)
            throws Exception {

        Field field =
            HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);

        return field.get(spout);
    }

    /**
     * Creates a Mockito mock of the package-private FileReader.
     *
     * The FileReader class cannot be imported because it is
     * not public. Reflection avoids this visibility restriction.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object createMockFileReader() throws Exception {

        Class<?> fileReaderClass = Class.forName(
            "org.apache.storm.hdfs.spout.FileReader"
        );

        return mock((Class) fileReaderClass);
    }

    /**
     * Obtains a method from the package-private FileReader type.
     */
    private Method getFileReaderMethod(
            String methodName,
            Class<?>... parameterTypes
    ) throws Exception {

        Class<?> fileReaderClass = Class.forName(
            "org.apache.storm.hdfs.spout.FileReader"
        );

        Method method = fileReaderClass.getDeclaredMethod(
            methodName,
            parameterTypes
        );

        method.setAccessible(true);

        return method;
    }

    /**
     * Configures a mocked FileReader to return a tuple.
     *
     * Mockito.doAnswer() is used because the FileReader type
     * is inaccessible at compile time from this package.
     */
    private void configureReaderTuple(
            Object reader,
            List<Object> tuple,
            Path filePath
    ) throws Exception {

        Method nextMethod =
            getFileReaderMethod("next");

        Method pathMethod =
            getFileReaderMethod("getFilePath");

        doAnswer(invocation -> tuple)
            .when(reader);

        // Mockito stubbing through reflection.
        // The reflective invocation registers the stubbed call.
        nextMethod.invoke(reader);

        doReturn(filePath)
            .when(reader);

        pathMethod.invoke(reader);
    }

    /**
     * Configures a mocked FileReader to throw IOException
     * when next() is called.
     */
    private void configureReaderIOException(
            Object reader,
            IOException exception,
            Path filePath
    ) throws Exception {

        Method nextMethod =
            getFileReaderMethod("next");

        Method pathMethod =
            getFileReaderMethod("getFilePath");

        doThrow(exception).when(reader);
        nextMethod.invoke(reader);

        doReturn(filePath).when(reader);
        pathMethod.invoke(reader);
    }

    /**
     * Verifies the number of calls to FileReader.next().
     *
     * Reflection is required because FileReader is
     * package-private.
     */
    private void verifyReaderNext(
            Object reader,
            int expectedInvocations
    ) throws Exception {

        Method nextMethod =
            getFileReaderMethod("next");

        Object verifiedReader = verify(
            reader,
            times(expectedInvocations)
        );

        nextMethod.invoke(verifiedReader);
    }

    // =========================================================
    // EXPERT 1: BASIC FUNCTIONALITY
    // =========================================================

    /**
     * Test 1: Successful open().
     *
     * Verifies that:
     * - Valid configuration is accepted.
     * - The collector is initialized.
     * - The lock directory is configured.
     * - Required directories are created.
     * - Runtime state is initialized.
     */
    @Test
    void testOpenWithValidConfiguration() throws Exception {
        configureValidSpout();

        assertDoesNotThrow(() ->
            spout.open(conf, context, collector)
        );

        assertSame(
            collector,
            spout.getCollector(),
            "The supplied collector should be stored"
        );

        assertEquals(
            new Path(tempDir.resolve("locks").toString()),
            spout.getLockDirPath(),
            "The lock directory should match the configuration"
        );

        assertTrue(
            Files.isDirectory(tempDir.resolve("archive")),
            "The archive directory should be created"
        );

        assertTrue(
            Files.isDirectory(tempDir.resolve("bad")),
            "The bad-files directory should be created"
        );

        assertTrue(
            Files.isDirectory(tempDir.resolve("locks")),
            "The lock directory should be created"
        );

        assertNotNull(
            getPrivateField("tracker"),
            "The progress tracker should be initialized"
        );

        assertNotNull(
            getPrivateField("inflight"),
            "The inflight map should be initialized"
        );

        assertNotNull(
            getPrivateField("retryList"),
            "The retry queue should be initialized"
        );

        verify(context).getThisTaskId();
        verify(context).getThisComponentId();
    }

    /**
     * Test 2: Basic nextTuple() functionality.
     *
     * Verifies that:
     * - A tuple returned by the reader is emitted.
     * - The tuple is associated with a message ID.
     * - The tuple counter increases.
     * - The emitted tuple is tracked as inflight.
     */
    @Test
    void testNextTupleEmitsTuple() throws Exception {
        configureValidSpout();

        // Disable acknowledgements for this test.
        conf.put("topology.acker.executors", 0);

        spout.open(conf, context, collector);

        Object reader = createMockFileReader();

        List<Object> tuple = Arrays.<Object>asList(
            "hello",
            "world"
        );

        configureReaderTuple(
            reader,
            tuple,
            new Path("/source/test.txt.inprogress")
        );

        setPrivateField("reader", reader);
        setPrivateField("fileReadCompletely", false);

        assertDoesNotThrow(() -> spout.nextTuple());

        verifyReaderNext(reader, 1);

        verify(collector, times(1)).emit(
            eq(tuple),
            any()
        );

        assertEquals(
            1L,
            getPrivateField("tupleCounter"),
            "The tuple counter should increase after emission"
        );

        Map<?, ?> inflight =
            (Map<?, ?>) getPrivateField("inflight");

        assertEquals(
            1,
            inflight.size(),
            "The emitted tuple should be tracked"
        );

        assertTrue(
            inflight.containsValue(tuple),
            "The inflight map should contain the emitted tuple"
        );
    }

    // =========================================================
    // EXPERT 2: CONFIGURATION EDGE CASES
    // =========================================================

    /**
     * Test 3: Missing HDFS URI.
     *
     * Expected behavior:
     * open() throws IllegalStateException when no HDFS URI
     * is supplied through configuration or setters.
     */
    @Test
    void testOpenWithoutHdfsUri() {
        spout.setReaderType("text")
             .setSourceDir("/source")
             .setArchiveDir("/archive")
             .setBadFilesDir("/bad");

        IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> spout.open(conf, context, collector)
        );

        assertEquals(
            "HDFS Uri not set on spout",
            exception.getMessage()
        );
    }

    /**
     * Test 4: Invalid reader type.
     *
     * Expected behavior:
     * open() rejects a reader class that cannot be found.
     */
    @Test
    void testOpenWithInvalidReaderType() {
        spout.setHdfsUri(tempDir.toUri().toString())
             .setReaderType("com.example.NonExistentReader")
             .setSourceDir("/source")
             .setArchiveDir("/archive")
             .setBadFilesDir("/bad");

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> spout.open(conf, context, collector)
        );

        assertTrue(
            exception.getMessage().contains(
                "not found in classpath"
            ),
            "The exception should explain that the reader class "
                + "was not found"
        );
    }

    /**
     * Test 5: Missing source directory.
     *
     * Expected behavior:
     * open() throws IllegalStateException because the
     * source directory is mandatory.
     */
    @Test
    void testOpenWithoutSourceDirectory() {
        spout.setHdfsUri(tempDir.toUri().toString())
             .setReaderType("text")
             .setArchiveDir(tempDir.resolve("archive").toString())
             .setBadFilesDir(tempDir.resolve("bad").toString());

        IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> spout.open(conf, context, collector)
        );

        assertEquals(
            "hdfsspout.source.dir setting is required",
            exception.getMessage()
        );
    }

    /**
     * Test 6: Archive directory points to a regular file.
     *
     * Expected behavior:
     * open() rejects an archive path that exists but is
     * not a directory.
     */
    @Test
    void testOpenWhenArchiveDirectoryIsFile() throws Exception {
        java.nio.file.Path archiveFile =
            tempDir.resolve("archive-file");

        Files.createFile(archiveFile);

        spout.setHdfsUri(tempDir.toUri().toString())
             .setReaderType("text")
             .setSourceDir(tempDir.resolve("source").toString())
             .setArchiveDir(archiveFile.toString())
             .setBadFilesDir(tempDir.resolve("bad").toString());

        IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> spout.open(conf, context, collector)
        );

        assertTrue(
            exception.getMessage().contains(
                "Archive directory is a file, not a dir"
            ),
            "An existing regular file must not be accepted "
                + "as an archive directory"
        );

        assertTrue(
            Files.isRegularFile(archiveFile),
            "The existing file should remain unchanged"
        );
    }

    /**
     * Test 7: Invalid commit frequency.
     *
     * Expected behavior:
     * A configured commit frequency of zero or less
     * causes IllegalArgumentException.
     */
    @Test
    void testOpenWithInvalidCommitFrequency() throws Exception {
        int[] invalidValues = {0, -1};

        for (int invalidValue : invalidValues) {
            HdfsSpout testSpout = new HdfsSpout();

            testSpout.setHdfsUri(tempDir.toUri().toString())
                     .setReaderType("text")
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
                     );

            Map<String, Object> testConf = new HashMap<>();

            testConf.put(
                "hdfsspout.commit.sec",
                invalidValue
            );

            try {
                IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> testSpout.open(
                        testConf,
                        context,
                        collector
                    ),
                    "Commit frequency " + invalidValue
                        + " should be rejected"
                );

                assertEquals(
                    "hdfsspout.commit.sec setting must be greater than 0",
                    exception.getMessage()
                );
            } finally {
                Field timerField =
                    HdfsSpout.class.getDeclaredField("commitTimer");

                timerField.setAccessible(true);

                Timer timer = (Timer) timerField.get(testSpout);

                if (timer != null) {
                    testSpout.close();
                }
            }
        }
    }

    // =========================================================
    // EXPERT 3: RUNTIME EDGE CASES AND EXCEPTIONS
    // =========================================================

    /**
     * Test 8: Retry a failed tuple.
     *
     * Expected behavior:
     * - A tuple is initially emitted.
     * - fail() adds it to the retry queue.
     * - nextTuple() emits the failed tuple again.
     * - The retry queue becomes empty.
     * - The reader is not asked for another tuple.
     */
    @Test
    void testNextTupleRetriesFailedTuple() throws Exception {
        configureValidSpout();

        conf.put("topology.acker.executors", 1);

        spout.open(conf, context, collector);

        Object reader = createMockFileReader();

        List<Object> tuple = Arrays.<Object>asList(
            "retry",
            "message"
        );

        configureReaderTuple(
            reader,
            tuple,
            new Path("/source/retry.txt.inprogress")
        );

        setPrivateField("reader", reader);
        setPrivateField("fileReadCompletely", false);

        // First emission.
        spout.nextTuple();

        Map<?, ?> inflight =
            (Map<?, ?>) getPrivateField("inflight");

        assertEquals(
            1,
            inflight.size(),
            "The initial tuple should be inflight"
        );

        Object messageId =
            inflight.keySet().iterator().next();

        // Simulate a failed acknowledgement.
        spout.fail(messageId);

        BlockingQueue<?> retryQueue =
            (BlockingQueue<?>) getPrivateField("retryList");

        assertEquals(
            1,
            retryQueue.size(),
            "The failed tuple should enter the retry queue"
        );

        // Retry the failed tuple.
        assertDoesNotThrow(() -> spout.nextTuple());

        verify(collector, times(2)).emit(
            eq(tuple),
            eq(messageId)
        );

        verifyReaderNext(reader, 1);

        assertTrue(
            retryQueue.isEmpty(),
            "The retry queue should be empty after retransmission"
        );

        assertEquals(
            1L,
            getPrivateField("tupleCounter"),
            "Retrying should not increment the new-tuple counter"
        );

        assertEquals(
            1,
            inflight.size(),
            "The retried tuple should be tracked as inflight"
        );
    }

    /**
     * Test 9: Maximum outstanding tuple limit.
     *
     * Expected behavior:
     * When acknowledgements are enabled and the number of
     * outstanding tuples reaches maxOutstanding,
     * nextTuple() must return without reading or emitting.
     */
    @Test
    void testNextTupleWhenMaxOutstandingReached()
            throws Exception {

        configureValidSpout();

        conf.put("topology.acker.executors", 1);

        spout.setMaxOutstanding(0);

        spout.open(conf, context, collector);

        Object reader = createMockFileReader();

        setPrivateField("reader", reader);
        setPrivateField("fileReadCompletely", false);

        assertDoesNotThrow(() -> spout.nextTuple());

        verifyReaderNext(reader, 0);

        verifyNoInteractions(collector);

        assertEquals(
            0L,
            getPrivateField("tupleCounter"),
            "No new tuple should be generated"
        );

        Map<?, ?> inflight =
            (Map<?, ?>) getPrivateField("inflight");

        assertTrue(
            inflight.isEmpty(),
            "No tuple should be added to the inflight map"
        );
    }

    /**
     * Test 10: IOException while reading a tuple.
     *
     * Expected behavior:
     * - FileReader.next() throws IOException.
     * - processNextTuple() catches the exception.
     * - nextTuple() returns normally.
     * - No tuple is emitted.
     * - No inflight message is recorded.
     */
    @Test
    void testNextTupleHandlesIOException() throws Exception {
        configureValidSpout();

        conf.put("topology.acker.executors", 0);

        spout.open(conf, context, collector);

        Object reader = createMockFileReader();

        configureReaderIOException(
            reader,
            new IOException("Simulated read failure"),
            new Path("/source/error.txt.inprogress")
        );

        setPrivateField("reader", reader);
        setPrivateField("fileReadCompletely", false);

        assertDoesNotThrow(
            () -> spout.nextTuple(),
            "IOException should be handled internally"
        );

        verifyReaderNext(reader, 1);

        verifyNoInteractions(collector);

        assertEquals(
            0L,
            getPrivateField("tupleCounter"),
            "The tuple counter should remain unchanged"
        );

        Map<?, ?> inflight =
            (Map<?, ?>) getPrivateField("inflight");

        assertTrue(
            inflight.isEmpty(),
            "A failed read must not create an inflight message"
        );

        assertSame(
            reader,
            getPrivateField("reader"),
            "The reader should remain available after "
                + "the IOException is caught"
        );
    }
}
