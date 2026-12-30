package org.apache.storm.hdfs.spout.llm;

import org.apache.hadoop.fs.Path;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_10_ToT, sulla variante C3.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: frequenza di commit da 0 a 1.

/**
 * JUnit 5 tests for HdfsSpout.
 *
 * Target methods:
 *
 * public void open(
 *     Map<String, Object> conf,
 *     TopologyContext context,
 *     SpoutOutputCollector collector)
 *
 * public void nextTuple()
 *
 * IMPORTANT:
 *
 * FileReader is package-private in
 * org.apache.storm.hdfs.spout.
 *
 * Because this test class must belong to
 * org.apache.storm.hdfs.spout.llm, it cannot import,
 * declare, or directly mock FileReader.
 *
 * The tests therefore use reflection to access the
 * private reader field and Mockito to create a mock
 * using the runtime Class object.
 *
 * This avoids compile-time references to FileReader.
 *
 * Total test methods: 10.
 */
public class HdfsSpoutLLMToTTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    private java.nio.file.Path sourceDir;
    private java.nio.file.Path archiveDir;
    private java.nio.file.Path badFilesDir;
    private java.nio.file.Path lockDir;

    private boolean openAttempted;

    @BeforeEach
    void setUp() throws IOException {

        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        conf = new HashMap<>();

        openAttempted = false;

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId()).thenReturn("test-spout");

        sourceDir = Files.createDirectory(
                tempDir.resolve("source"));

        archiveDir = tempDir.resolve("archive");
        badFilesDir = tempDir.resolve("bad");
        lockDir = tempDir.resolve("locks");

        spout.setHdfsUri("file:///")
                .setReaderType("text")
                .setSourceDir(sourceDir.toString())
                .setArchiveDir(archiveDir.toString())
                .setBadFilesDir(badFilesDir.toString())
                .setLockDir(lockDir.toString())
                .setCommitFrequencySec(1);
    }

    @AfterEach
    void tearDown() {

        if (spout != null && openAttempted) {
            spout.close();
        }
    }

    /**
     * Sets a private field using reflection.
     */
    private void setPrivateField(
            String fieldName,
            Object value) throws Exception {

        Field field =
                HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);
        field.set(spout, value);
    }

    /**
     * Reads a private field using reflection.
     */
    private Object getPrivateField(
            String fieldName) throws Exception {

        Field field =
                HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);

        return field.get(spout);
    }

    /**
     * Opens the spout and records that initialization
     * has been attempted.
     */
    private void openSpout() {

        openAttempted = true;

        spout.open(conf, context, collector);
    }

    /**
     * Creates a Mockito mock of the package-private
     * FileReader type without referencing that type
     * directly in Java source code.
     *
     * Reflection obtains the runtime Class object from
     * the private reader field.
     *
     * Mockito.mock(Class) can then create the mock.
     *
     * The mock is injected into HdfsSpout.reader.
     *
     * The returned Object can be used with Mockito
     * verification methods without requiring FileReader
     * to be accessible at compile time.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object injectMockReader() throws Exception {

        Field readerField =
                HdfsSpout.class.getDeclaredField("reader");

        readerField.setAccessible(true);

        Class readerClass = readerField.getType();

        Object readerMock = mock(readerClass);

        readerField.set(spout, readerMock);

        setPrivateField("fileReadCompletely", false);

        return readerMock;
    }

    /**
     * Configures the package-private FileReader mock.
     *
     * Mockito's default Answer is used to configure
     * reader.next() and reader.getFilePath().
     *
     * This avoids invoking inaccessible methods directly.
     *
     * If readFailure is non-null, next() throws it.
     * Otherwise, next() returns the supplied tuple.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object injectConfiguredReader(
            final List<Object> tuple,
            final IOException readFailure) throws Exception {

        Field readerField =
                HdfsSpout.class.getDeclaredField("reader");

        readerField.setAccessible(true);

        Class readerClass = readerField.getType();

        final Path filePath = new Path(
                sourceDir.resolve(
                        "test.txt.inprogress").toString());

        Object readerMock = mock(
                readerClass,
                invocation -> {

                    String methodName =
                            invocation.getMethod().getName();

                    if ("next".equals(methodName)) {

                        if (readFailure != null) {
                            throw readFailure;
                        }

                        return tuple;
                    }

                    if ("getFilePath".equals(methodName)) {
                        return filePath;
                    }

                    if ("getFileOffset".equals(methodName)) {
                        return null;
                    }

                    if ("close".equals(methodName)) {
                        return null;
                    }

                    return RETURNS_DEFAULTS.answer(invocation);
                });

        readerField.set(spout, readerMock);

        setPrivateField("fileReadCompletely", false);

        return readerMock;
    }

    /**
     * Verifies the number of invocations of a method
     * on a package-private mock.
     *
     * Mockito.mockingDetails() exposes invocation
     * information without requiring access to the
     * mocked class at compile time.
     */
    private void assertMethodInvocationCount(
            Object mockObject,
            String methodName,
            int expectedCount) {

        long actualCount = mockingDetails(mockObject)
                .getInvocations()
                .stream()
                .filter(invocation ->
                        methodName.equals(
                                invocation.getMethod().getName()))
                .count();

        assertEquals(
                expectedCount,
                actualCount,
                "Unexpected invocation count for " + methodName);
    }

    // =========================================================
    // EXPERT 1: FUNCTIONAL TESTING
    // =========================================================

    /**
     * TEST 1
     *
     * Method: open()
     *
     * Scenario:
     * All required configuration parameters are valid.
     *
     * Expected:
     * - Initialization succeeds.
     * - Collector and configuration are stored.
     * - Progress tracker and filesystem are initialized.
     * - Required directories exist.
     */
    @Test
    void testOpenWithValidConfiguration() throws Exception {

        assertDoesNotThrow(this::openSpout);

        assertSame(
                collector,
                spout.getCollector(),
                "Collector should be initialized correctly");

        assertAll(
                () -> assertTrue(
                        Files.isDirectory(archiveDir),
                        "Archive directory should exist"),

                () -> assertTrue(
                        Files.isDirectory(badFilesDir),
                        "Bad files directory should exist"),

                () -> assertTrue(
                        Files.isDirectory(lockDir),
                        "Lock directory should exist"),

                () -> assertEquals(
                        new Path(lockDir.toString()),
                        spout.getLockDirPath(),
                        "Lock directory path should match configuration")
        );

        assertSame(
                conf,
                getPrivateField("conf"),
                "Configuration should be stored");

        assertNotNull(
                getPrivateField("tracker"),
                "Progress tracker should be initialized");

        assertNotNull(
                getPrivateField("hdfs"),
                "HDFS FileSystem should be initialized");

        assertEquals(
                "test-spout",
                getPrivateField("spoutId"),
                "Spout ID should match topology context");
    }

    /**
     * TEST 2
     *
     * Method: nextTuple()
     *
     * Scenario:
     * A reader provides a valid tuple.
     *
     * Expected:
     * - Tuple is emitted once.
     * - Message ID is generated.
     * - Tuple is registered as inflight.
     * - Tuple counter increases.
     */
    @Test
    void testNextTupleEmitsValidTuple() throws Exception {

        openSpout();

        List<Object> tuple = Arrays.asList(
                "test-message",
                123);

        Object reader = injectConfiguredReader(
                tuple,
                null);

        assertDoesNotThrow(spout::nextTuple);

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1)).emit(
                eq(tuple),
                messageIdCaptor.capture());

        Object messageId = messageIdCaptor.getValue();

        assertNotNull(
                messageId,
                "Emitted tuple must have a message ID");

        assertMethodInvocationCount(
                reader,
                "next",
                1);

        assertEquals(
                1L,
                getPrivateField("tupleCounter"),
                "Tuple counter should increase by one");

        Map<?, ?> inflight =
                (Map<?, ?>) getPrivateField("inflight");

        assertEquals(
                1,
                inflight.size(),
                "One tuple should be inflight");

        assertEquals(
                tuple,
                inflight.get(messageId),
                "Inflight map should contain the emitted tuple");

        assertEquals(
                false,
                getPrivateField("fileReadCompletely"),
                "File should not be marked complete");
    }

    // =========================================================
    // EXPERT 2: EDGE-CASE TESTING
    // =========================================================

    /**
     * TEST 3
     *
     * Method: open()
     *
     * Scenario:
     * HDFS URI is missing.
     *
     * Expected:
     * IllegalStateException is thrown.
     */
    @Test
    void testOpenWithMissingHdfsUri() {

        spout.setHdfsUri(null);

        conf.remove("hdfsspout.hdfs");

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        this::openSpout);

        assertTrue(
                exception.getMessage().contains(
                        "HDFS Uri not set on spout"),
                "Exception should identify missing HDFS URI");
    }

    /**
     * TEST 4
     *
     * Method: open()
     *
     * Scenario:
     * Reader type does not exist.
     *
     * Expected:
     * IllegalArgumentException is thrown.
     */
    @Test
    void testOpenWithInvalidReaderType() {

        spout.setReaderType(
                "com.example.NonExistentHdfsReader");

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        this::openSpout);

        assertTrue(
                exception.getMessage().contains(
                        "not found in classpath"),
                "Exception should identify invalid reader");

        assertNotNull(
                exception.getCause(),
                "Class loading failure should be preserved");
    }

    /**
     * TEST 5
     *
     * Method: open()
     *
     * Scenario:
     * Required source directory is missing.
     *
     * Expected:
     * IllegalStateException is thrown.
     */
    @Test
    void testOpenWithMissingSourceDirectory() {

        spout.setSourceDir(null);

        conf.remove("hdfsspout.source.dir");

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        this::openSpout);

        assertTrue(
                exception.getMessage().contains(
                        "hdfsspout.source.dir setting is required"),
                "Exception should identify missing source directory");
    }

    /**
     * TEST 6
     *
     * Method: open()
     *
     * Scenario:
     * Archive directory points to a regular file.
     *
     * Expected:
     * Directory validation rejects the path.
     */
    @Test
    void testOpenWithArchiveDirectoryPointingToFile()
            throws IOException {

        java.nio.file.Path archiveFile =
                tempDir.resolve("archive-file.txt");

        Files.createFile(archiveFile);

        spout.setArchiveDir(archiveFile.toString());

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        this::openSpout);

        assertTrue(
                exception.getMessage().contains(
                        "Archive directory is a file, not a dir"),
                "Exception should identify invalid archive path");

        assertTrue(
                Files.isRegularFile(archiveFile),
                "Existing file should remain unchanged");
    }

    /**
     * TEST 7
     *
     * Method: open()
     *
     * Scenario:
     * Commit frequency is explicitly configured as zero.
     *
     * Expected:
     * IllegalStateException is thrown.
     */
    @Test
    void testOpenWithInvalidCommitFrequency() {

        conf.put("hdfsspout.commit.sec", 0);

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        this::openSpout);

        assertTrue(
                exception.getMessage().contains(
                        "hdfsspout.commit.sec setting must be greater than 0"),
                "Exception should explain invalid commit frequency");
    }

    /**
     * TEST 8
     *
     * Method: nextTuple()
     *
     * Scenario:
     * Reader reaches end of file and returns null.
     *
     * ACK mode is enabled by default.
     *
     * Expected:
     * - No tuple emitted.
     * - File marked completely read.
     * - Tuple counter remains unchanged.
     */
    @Test
    void testNextTupleWhenReaderReturnsNull()
            throws Exception {

        openSpout();

        Object reader = injectConfiguredReader(
                null,
                null);

        assertDoesNotThrow(spout::nextTuple);

        assertMethodInvocationCount(
                reader,
                "next",
                1);

        verifyNoInteractions(collector);

        assertEquals(
                true,
                getPrivateField("fileReadCompletely"),
                "File should be marked completely read");

        assertEquals(
                0L,
                getPrivateField("tupleCounter"),
                "No tuples should have been processed");

        Map<?, ?> inflight =
                (Map<?, ?>) getPrivateField("inflight");

        assertTrue(
                inflight.isEmpty(),
                "No tuples should be inflight");
    }

    // =========================================================
    // EXPERT 3: EXCEPTION AND RECOVERY TESTING
    // =========================================================

    /**
     * TEST 9
     *
     * Method: nextTuple()
     *
     * Scenario:
     * Reader throws IOException.
     *
     * Expected:
     * - IOException is handled internally.
     * - No tuple is emitted.
     * - No inflight tuple is registered.
     */
    @Test
    void testNextTupleHandlesIOException()
            throws Exception {

        openSpout();

        Object reader = injectConfiguredReader(
                null,
                new IOException(
                        "Simulated HDFS read failure"));

        assertDoesNotThrow(
                spout::nextTuple,
                "IOException should be handled internally");

        assertMethodInvocationCount(
                reader,
                "next",
                1);

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getPrivateField("tupleCounter"),
                "Failed reads should not increase tuple counter");

        Map<?, ?> inflight =
                (Map<?, ?>) getPrivateField("inflight");

        assertTrue(
                inflight.isEmpty(),
                "Failed reads should not register inflight tuples");
    }

    /**
     * TEST 10
     *
     * Method: nextTuple()
     *
     * Scenario:
     * A previously emitted tuple fails.
     *
     * Expected:
     * - Failed tuple enters retry queue.
     * - nextTuple() re-emits the same tuple.
     * - Original message ID is reused.
     * - Retry queue becomes empty.
     * - Reader is not invoked again.
     * - Tuple counter does not increase.
     */
    @Test
    void testNextTupleRetriesFailedTuple()
            throws Exception {

        openSpout();

        List<Object> tuple =
                Collections.singletonList("retry-message");

        Object reader = injectConfiguredReader(
                tuple,
                null);

        // Step 1: Emit original tuple.
        spout.nextTuple();

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1)).emit(
                eq(tuple),
                messageIdCaptor.capture());

        Object originalMessageId =
                messageIdCaptor.getValue();

        assertNotNull(originalMessageId);

        assertEquals(
                1L,
                getPrivateField("tupleCounter"));

        // Step 2: Simulate failure.
        spout.fail(originalMessageId);

        Map<?, ?> inflightAfterFailure =
                (Map<?, ?>) getPrivateField("inflight");

        assertTrue(
                inflightAfterFailure.isEmpty(),
                "Failed tuple should be removed from inflight");

        Queue<?> retryQueue =
                (Queue<?>) getPrivateField("retryList");

        assertEquals(
                1,
                retryQueue.size(),
                "Failed tuple should enter retry queue");

        // Step 3: Retry failed tuple.
        assertDoesNotThrow(spout::nextTuple);

        // Step 4: Verify both emissions.
        ArgumentCaptor<Object> allMessageIds =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(2)).emit(
                eq(tuple),
                allMessageIds.capture());

        List<Object> emittedIds =
                allMessageIds.getAllValues();

        assertEquals(
                2,
                emittedIds.size(),
                "Tuple should be emitted twice");

        assertSame(
                originalMessageId,
                emittedIds.get(0),
                "First emission should use original message ID");

        assertSame(
                originalMessageId,
                emittedIds.get(1),
                "Retry should reuse original message ID");

        // Step 5: Verify retry queue cleanup.
        assertTrue(
                retryQueue.isEmpty(),
                "Retry queue should be empty after retry");

        // Step 6: Verify reader was not invoked again.
        assertMethodInvocationCount(
                reader,
                "next",
                1);

        // Step 7: Verify retry did not increment counter.
        assertEquals(
                1L,
                getPrivateField("tupleCounter"),
                "Retry should not increment tuple counter");

        // Step 8: Verify tuple is inflight again.
        Map<?, ?> inflightAfterRetry =
                (Map<?, ?>) getPrivateField("inflight");

        assertEquals(
                1,
                inflightAfterRetry.size(),
                "Retried tuple should be registered as inflight");

        assertEquals(
                tuple,
                inflightAfterRetry.get(originalMessageId),
                "Inflight entry should contain retried tuple");
    }
}
