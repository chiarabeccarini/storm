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

import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Timer;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_10_ToT.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: frequenza di commit da 0 a 1, tolto un test con il risultato atteso sbagliato.
class HdfsSpoutLLMToTTest {

    /*
     * Method signatures under test:
     *
     * public void open(
     *     Map<String, Object> conf,
     *     TopologyContext context,
     *     SpoutOutputCollector collector
     * )
     *
     * public void nextTuple()
     *
     * FileReader is package-private in org.apache.storm.hdfs.spout.
     *
     * Because this test class must belong to
     * org.apache.storm.hdfs.spout.llm, FileReader cannot be
     * imported or referenced directly.
     *
     * Instead, the tests load FileReader using Class.forName(),
     * create Mockito mocks reflectively, and inject them into
     * HdfsSpout using reflection.
     *
     * This approach requires only JUnit 5 and Mockito.
     */

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    private java.nio.file.Path sourceDir;
    private java.nio.file.Path archiveDir;
    private java.nio.file.Path badDir;
    private java.nio.file.Path lockDir;

    @BeforeEach
    void setUp() throws IOException {

        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        conf = new HashMap<>();

        sourceDir = Files.createDirectories(
                tempDir.resolve("source")
        );

        archiveDir = Files.createDirectories(
                tempDir.resolve("archive")
        );

        badDir = Files.createDirectories(
                tempDir.resolve("bad")
        );

        lockDir = Files.createDirectories(
                tempDir.resolve("locks")
        );

        when(context.getThisTaskId()).thenReturn(1);

        when(context.getThisComponentId())
                .thenReturn("test-spout");

        spout.setHdfsUri("file:///")
                .setReaderType("text")
                .setSourceDir(sourceDir.toString())
                .setArchiveDir(archiveDir.toString())
                .setBadFilesDir(badDir.toString())
                .setLockDir(lockDir.toString())
                .setCommitFrequencySec(1)
                .withOutputFields("line");

        // Disable acknowledgments by default.
        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);
    }

    @AfterEach
    void tearDown() throws Exception {

        Field timerField = HdfsSpout.class.getDeclaredField(
                "commitTimer"
        );

        timerField.setAccessible(true);

        Timer timer = (Timer) timerField.get(spout);

        if (timer != null) {
            timer.cancel();
        }
    }

    /*
     * ============================================================
     * EXPERT 1: INITIALIZATION AND CONFIGURATION
     * ============================================================
     */

    /**
     * Test 1: Successful initialization.
     *
     * Verifies that open() accepts valid configuration,
     * initializes the collector, and configures the lock path.
     */
    @Test
    void testOpenWithValidConfiguration() {

        assertDoesNotThrow(
                () -> spout.open(conf, context, collector)
        );

        assertSame(
                collector,
                spout.getCollector(),
                "The collector should be stored during initialization"
        );

        assertEquals(
                new Path(lockDir.toString()),
                spout.getLockDirPath(),
                "The configured lock directory should be used"
        );

        verify(context).getThisTaskId();

        verify(context).getThisComponentId();
    }

    /**
     * Test 2: Missing HDFS URI.
     *
     * Verifies that open() throws RuntimeException when
     * the required HDFS URI is missing.
     */
    @Test
    void testOpenWithMissingHdfsUri() {

        spout.setHdfsUri(null);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> spout.open(conf, context, collector)
        );

        assertEquals(
                "HDFS Uri not set on spout",
                exception.getMessage()
        );
    }

    /**
     * Test 3: Invalid reader type.
     *
     * Verifies that open() rejects a reader class
     * that does not exist.
     */
    @Test
    void testOpenWithInvalidReaderType() {

        spout.setReaderType(
                "com.example.NonExistentFileReader"
        );

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> spout.open(conf, context, collector)
        );

        assertTrue(
                exception.getMessage().contains(
                        "not found in classpath"
                ),
                "An invalid reader class should be rejected"
        );
    }

    /**
     * Test 4: Invalid commit frequency.
     *
     * Verifies that open() rejects a configured commit
     * frequency of zero seconds.
     */
    @Test
    void testOpenWithInvalidCommitFrequency() throws Exception {

        String configKey = getConfigConstant(
                "COMMIT_FREQ_SEC"
        );

        conf.put(configKey, 0);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> spout.open(conf, context, collector)
        );

        assertTrue(
                exception.getMessage().contains(
                        "setting must be greater than 0"
                ),
                "Zero commit frequency should be rejected"
        );
    }

    /*
     * ============================================================
     * EXPERT 2: NORMAL TUPLE PROCESSING
     * ============================================================
     */

    /**
     * Test 5: Basic nextTuple() functionality.
     *
     * Verifies that a tuple returned by the reader
     * is emitted through the collector.
     */
    @Test
    void testNextTupleEmitsData() throws Exception {

        spout.open(conf, context, collector);

        List<Object> tuple = Arrays.asList("test-line");

        AtomicInteger readCount = new AtomicInteger(0);

        Object reader = createMockReader(
                tuple,
                false,
                readCount,
                new AtomicInteger(0),
                "test.txt.inprogress"
        );

        injectReader(reader);

        spout.nextTuple();

        assertEquals(
                1,
                readCount.get(),
                "The reader should be invoked exactly once"
        );

        verify(collector, times(1)).emit(
                eq(tuple),
                any()
        );
    }

    /**
     * Test 6: Named output stream.
     *
     * Verifies that nextTuple() emits to the configured
     * stream instead of the default stream.
     */
    @Test
    void testNextTupleEmitsToNamedStream() throws Exception {

        spout.withOutputStream("custom-stream");

        spout.open(conf, context, collector);

        List<Object> tuple = Arrays.asList("stream-data");

        AtomicInteger readCount = new AtomicInteger(0);

        Object reader = createMockReader(
                tuple,
                false,
                readCount,
                new AtomicInteger(0),
                "stream.txt.inprogress"
        );

        injectReader(reader);

        spout.nextTuple();

        assertEquals(
                1,
                readCount.get()
        );

        verify(collector, times(1)).emit(
                eq("custom-stream"),
                eq(tuple),
                any()
        );

        verify(collector, never()).emit(
                anyList(),
                any()
        );
    }

    /*
     * ============================================================
     * EXPERT 3: EDGE CASES AND EXCEPTION HANDLING
     * ============================================================
     */

    /**
     * Test 7: Retry previously failed tuple.
     *
     * Verifies that failed tuples are re-emitted before
     * any new records are read.
     */
    @Test
    void testNextTupleRetriesFailedTuple() throws Exception {

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);

        spout.open(conf, context, collector);

        List<Object> tuple = Arrays.asList("retry-data");

        AtomicInteger readCount = new AtomicInteger(0);

        Object reader = createMockReader(
                tuple,
                false,
                readCount,
                new AtomicInteger(0),
                "retry.txt.inprogress"
        );

        injectReader(reader);

        // First emission.
        spout.nextTuple();

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1)).emit(
                eq(tuple),
                messageIdCaptor.capture()
        );

        Object messageId = messageIdCaptor.getValue();

        assertNotNull(
                messageId,
                "The emitted tuple should have a message ID"
        );

        assertEquals(
                1,
                readCount.get(),
                "The reader should have supplied one tuple"
        );

        // Simulate tuple failure.
        spout.fail(messageId);

        clearInvocations(collector);

        int readsBeforeRetry = readCount.get();

        // Retry the failed tuple.
        spout.nextTuple();

        verify(collector, times(1)).emit(
                eq(tuple),
                same(messageId)
        );

        assertEquals(
                readsBeforeRetry,
                readCount.get(),
                "Retrying must not read another tuple"
        );
    }

    /**
     * Test 8: Maximum outstanding tuple limit.
     *
     * Verifies that nextTuple() does not read or emit
     * new tuples when the outstanding tuple limit
     * has already been reached.
     */
    @Test
    void testNextTupleRespectsMaxOutstanding() throws Exception {

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);

        spout.setMaxOutstanding(0);

        spout.open(conf, context, collector);

        AtomicInteger readCount = new AtomicInteger(0);

        Object reader = createMockReader(
                Arrays.asList("blocked-data"),
                false,
                readCount,
                new AtomicInteger(0),
                "blocked.txt.inprogress"
        );

        injectReader(reader);

        spout.nextTuple();

        assertEquals(
                0,
                readCount.get(),
                "No records should be read when the limit is reached"
        );

        verifyNoInteractions(collector);
    }

    /**
     * Test 9: IOException during tuple reading.
     *
     * Verifies that nextTuple() catches an IOException
     * and returns without emitting data.
     */
    @Test
    void testNextTupleHandlesIOException() throws Exception {

        spout.open(conf, context, collector);

        AtomicInteger readCount = new AtomicInteger(0);

        Object reader = createMockReader(
                null,
                true,
                readCount,
                new AtomicInteger(0),
                "error.txt.inprogress"
        );

        injectReader(reader);

        assertDoesNotThrow(
                () -> spout.nextTuple(),
                "IOException should be handled internally"
        );

        assertEquals(
                1,
                readCount.get(),
                "The reader should have been invoked once"
        );

        verifyNoInteractions(collector);
    }

    /*
     * ============================================================
     * REFLECTION AND MOCKING UTILITIES
     * ============================================================
     */

    /**
     * Creates a Mockito mock of the package-private FileReader.
     *
     * FileReader cannot be imported because it is not public
     * and this test class belongs to a different package.
     *
     * Loading the class reflectively avoids compile-time
     * references to the inaccessible type.
     *
     * The mock handles the FileReader methods used by
     * HdfsSpout.nextTuple():
     *
     * - next()
     * - getFilePath()
     * - getFileOffset()
     * - close()
     *
     * @param tuple          tuple returned by next()
     * @param throwIOException whether next() should throw IOException
     * @param readCount      counter for next() invocations
     * @param closeCount     counter for close() invocations
     * @param fileName       simulated input file name
     *
     * @return mocked FileReader as Object
     */
    private Object createMockReader(
            List<Object> tuple,
            boolean throwIOException,
            AtomicInteger readCount,
            AtomicInteger closeCount,
            String fileName
    ) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        Path filePath = new Path(
                sourceDir.toString(),
                fileName
        );

        Answer<Object> answer = invocation -> {

            String methodName =
                    invocation.getMethod().getName();

            switch (methodName) {

                case "next":

                    readCount.incrementAndGet();

                    if (throwIOException) {
                        throw new IOException(
                                "Simulated HDFS read failure"
                        );
                    }

                    return tuple;

                case "getFilePath":

                    return filePath;

                case "getFileOffset":

                    /*
                     * Returning null is sufficient for these tests.
                     *
                     * HdfsSpout creates a MessageId containing
                     * the offset, but the tested emission and
                     * retry paths do not require a non-null offset.
                     *
                     * commitProgress() also returns immediately
                     * when the supplied offset is null.
                     */
                    return null;

                case "close":

                    closeCount.incrementAndGet();

                    return null;

                case "toString":

                    return "MockFileReader[" + fileName + "]";

                case "hashCode":

                    return System.identityHashCode(
                            invocation.getMock()
                    );

                case "equals":

                    return invocation.getMock()
                            == invocation.getArgument(0);

                default:

                    return RETURNS_DEFAULTS.answer(invocation);
            }
        };

        /*
         * Mockito accepts Class<T> and Answer<?>.
         *
         * Class<?> allows the mock to be created without
         * referencing the package-private FileReader type.
         */
        return mock(readerClass, answer);
    }

    /**
     * Injects the reflectively created FileReader mock
     * into the private reader field of HdfsSpout.
     *
     * Also resets fileReadCompletely so nextTuple()
     * attempts to read from the injected reader.
     */
    private void injectReader(Object reader) throws Exception {

        setPrivateField(
                "reader",
                reader
        );

        setPrivateField(
                "fileReadCompletely",
                false
        );
    }

    /**
     * Sets a private field on the HdfsSpout instance.
     */
    private void setPrivateField(
            String fieldName,
            Object value
    ) throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(
                fieldName
        );

        field.setAccessible(true);

        field.set(spout, value);
    }

    /**
     * Retrieves a configuration constant from the
     * package-private Configs class.
     *
     * Reflection is used because Configs may not be
     * accessible from the required test package.
     */
    private String getConfigConstant(
            String constantName
    ) throws Exception {

        Class<?> configsClass = Class.forName(
                "org.apache.storm.hdfs.spout.Configs"
        );

        Field field = configsClass.getDeclaredField(
                constantName
        );

        field.setAccessible(true);

        return (String) field.get(null);
    }
}
