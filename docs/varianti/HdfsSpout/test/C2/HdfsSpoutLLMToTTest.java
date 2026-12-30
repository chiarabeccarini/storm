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
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Timer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_10_ToT, sulla variante C2.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.

class HdfsSpoutLLMToTTest {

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
        when(context.getThisComponentId()).thenReturn("test-spout");
    }

    @AfterEach
    void tearDown() throws Exception {
        Timer timer = (Timer) getField("commitTimer");

        if (timer != null) {
            timer.cancel();
        }
    }

    /**
     * Sets a private field using reflection.
     */
    private void setField(String fieldName, Object value)
            throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(spout, value);
    }

    /**
     * Reads a private field using reflection.
     */
    private Object getField(String fieldName)
            throws Exception {

        Field field = HdfsSpout.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(spout);
    }

    /**
     * Creates a Mockito mock of the package-private FileReader
     * without referencing its type directly.
     *
     * This avoids compile-time access errors because FileReader
     * is not public in org.apache.storm.hdfs.spout.
     */
    private Object createMockFileReader() throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        return Mockito.mock(readerClass);
    }

    /**
     * Invokes a method on the package-private FileReader
     * through reflection.
     */
    private Object invokeReaderMethod(
            Object reader,
            String methodName,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {

        java.lang.reflect.Method method =
                reader.getClass().getMethod(
                        methodName,
                        parameterTypes
                );

        method.setAccessible(true);

        return method.invoke(reader, arguments);
    }

    /**
     * Configures a Mockito FileReader mock using reflection.
     *
     * Mockito.doReturn() is used to configure methods
     * without directly referencing FileReader.
     */
    private void configureReader(
            Object reader,
            List<Object> tuple,
            Path filePath) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        java.lang.reflect.Method nextMethod =
                readerClass.getDeclaredMethod("next");

        java.lang.reflect.Method pathMethod =
                readerClass.getDeclaredMethod("getFilePath");

        nextMethod.setAccessible(true);
        pathMethod.setAccessible(true);

        Object nextStub = Mockito.doReturn(tuple).when(reader);
        nextMethod.invoke(nextStub);

        Object pathStub = Mockito.doReturn(filePath).when(reader);
        pathMethod.invoke(pathStub);
    }

    /**
     * Configures a FileReader mock to throw IOException.
     */
    private void configureReaderIOException(
            Object reader,
            IOException exception,
            Path filePath) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        java.lang.reflect.Method nextMethod =
                readerClass.getDeclaredMethod("next");

        java.lang.reflect.Method pathMethod =
                readerClass.getDeclaredMethod("getFilePath");

        nextMethod.setAccessible(true);
        pathMethod.setAccessible(true);

        Object nextStub =
                Mockito.doThrow(exception).when(reader);

        nextMethod.invoke(nextStub);

        Object pathStub =
                Mockito.doReturn(filePath).when(reader);

        pathMethod.invoke(pathStub);
    }

    /**
     * Verifies how many times FileReader.next() was called.
     */
    private void verifyReaderNext(
            Object reader,
            int expectedCalls) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        java.lang.reflect.Method nextMethod =
                readerClass.getDeclaredMethod("next");

        nextMethod.setAccessible(true);

        Object verifiedReader =
                Mockito.verify(reader, Mockito.times(expectedCalls));

        nextMethod.invoke(verifiedReader);
    }

    /**
     * Creates a valid configuration using the local
     * Hadoop filesystem.
     */
    private void configureValidSpout() {

        conf.put("hdfsspout.hdfs", "file:///");

        conf.put(
                "hdfsspout.reader.type",
                "text"
        );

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

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);
    }

    /**
     * Test 1: Basic open() functionality.
     *
     * Verifies that valid configuration initializes the spout,
     * stores the collector, and creates required directories.
     */
    @Test
    void testOpenWithValidConfiguration() {

        configureValidSpout();

        assertDoesNotThrow(
                () -> spout.open(conf, context, collector)
        );

        assertSame(
                collector,
                spout.getCollector(),
                "The collector should be stored by open()"
        );

        assertEquals(
                new Path(tempDir.resolve("locks").toString()),
                spout.getLockDirPath(),
                "The configured lock directory should be used"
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
    }

    /**
     * Test 2: Missing mandatory HDFS URI.
     *
     * Verifies that open() rejects configurations
     * without an HDFS URI.
     */
    @Test
    void testOpenWithoutHdfsUriThrowsException() {

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertEquals(
                "HDFS Uri not set on spout",
                exception.getMessage()
        );
    }

    /**
     * Test 3: Invalid reader configuration.
     *
     * Verifies that open() rejects an unknown reader class.
     */
    @Test
    void testOpenWithInvalidReaderTypeThrowsException() {

        configureValidSpout();

        conf.put(
                "hdfsspout.reader.type",
                "com.example.NonExistentReader"
        );

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertTrue(
                exception.getMessage()
                        .contains("not found in classpath"),
                "An unknown reader should be rejected"
        );
    }

    /**
     * Test 4: Missing source directory.
     *
     * Verifies that open() rejects a configuration
     * without the required source directory.
     */
    @Test
    void testOpenWithoutSourceDirectoryThrowsException() {

        configureValidSpout();

        conf.remove("hdfsspout.source.dir");

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertTrue(
                exception.getMessage()
                        .contains("hdfsspout.source.dir"),
                "The exception should identify the missing setting"
        );
    }

    /**
     * Test 5: Invalid commit frequency.
     *
     * Verifies that an explicitly configured commit frequency
     * of zero is rejected.
     */
    @Test
    void testOpenWithInvalidCommitFrequencyThrowsException() {

        configureValidSpout();

        conf.put("hdfsspout.commit.sec", 0);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertTrue(
                exception.getMessage()
                        .contains("hdfsspout.commit.sec"),
                "The exception should identify the invalid setting"
        );
    }

    /**
     * Test 6: Archive directory is a regular file.
     *
     * Verifies that open() rejects an archive path
     * that exists but is not a directory.
     */
    @Test
    void testOpenWhenArchiveDirectoryIsFileThrowsException()
            throws IOException {

        configureValidSpout();

        java.nio.file.Path archiveFile =
                tempDir.resolve("archive-file");

        Files.createFile(archiveFile);

        conf.put(
                "hdfsspout.archive.dir",
                archiveFile.toString()
        );

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> spout.open(
                                conf,
                                context,
                                collector
                        )
                );

        assertTrue(
                exception.getMessage()
                        .contains("directory is a file"),
                "A regular file cannot be used as an archive directory"
        );
    }

    /**
     * Test 7: Basic nextTuple() functionality.
     *
     * Verifies that a tuple returned by the reader
     * is emitted through the collector.
     *
     * The package-private FileReader is mocked using reflection.
     */
    @Test
    void testNextTupleEmitsTuple() throws Exception {

        Object reader = createMockFileReader();

        List<Object> tuple =
                Arrays.asList("hello", "world");

        configureReader(
                reader,
                tuple,
                new Path("/source/test.txt.inprogress")
        );

        setField("reader", reader);
        setField("collector", collector);
        setField("fileReadCompletely", false);
        setField("ackEnabled", false);

        assertDoesNotThrow(() -> spout.nextTuple());

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1)).emit(
                eq(tuple),
                messageIdCaptor.capture()
        );

        assertNotNull(
                messageIdCaptor.getValue(),
                "An emitted tuple should have a message ID"
        );

        verifyReaderNext(reader, 1);

        assertEquals(
                1L,
                getField("tupleCounter"),
                "The tuple counter should increase after emission"
        );
    }

    /**
     * Test 8: Retry handling in nextTuple().
     *
     * Verifies that a failed tuple is re-emitted
     * before reading another tuple.
     */
    @Test
    void testNextTupleRetriesFailedTuple() throws Exception {

        Object reader = createMockFileReader();

        List<Object> tuple =
                Arrays.asList("retry", "message");

        configureReader(
                reader,
                tuple,
                new Path("/source/retry.txt.inprogress")
        );

        setField("reader", reader);
        setField("collector", collector);
        setField("fileReadCompletely", false);
        setField("ackEnabled", false);

        // First emission.
        spout.nextTuple();

        ArgumentCaptor<Object> messageIdCaptor =
                ArgumentCaptor.forClass(Object.class);

        verify(collector).emit(
                eq(tuple),
                messageIdCaptor.capture()
        );

        Object messageId = messageIdCaptor.getValue();

        assertNotNull(messageId);

        // Enable ACK mode so fail() queues the tuple.
        setField("ackEnabled", true);

        spout.fail(messageId);

        // The next call should re-emit the failed tuple.
        spout.nextTuple();

        verify(collector, times(2)).emit(
                eq(tuple),
                eq(messageId)
        );

        // Retry must take priority over reading new data.
        verifyReaderNext(reader, 1);

        assertEquals(
                1L,
                getField("tupleCounter"),
                "Retrying should not increment the tuple counter"
        );
    }

    /**
     * Test 9: Maximum outstanding tuple limit.
     *
     * Verifies that nextTuple() does not read new tuples
     * when ACK mode is enabled and the outstanding
     * tuple limit has been reached.
     */
    @Test
    void testNextTupleStopsAtMaxOutstanding()
            throws Exception {

        configureValidSpout();

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 1);

        conf.put("hdfsspout.max.outstanding", 0);

        spout.open(conf, context, collector);

        Object reader = createMockFileReader();

        setField("reader", reader);
        setField("fileReadCompletely", false);

        assertDoesNotThrow(() -> spout.nextTuple());

        verifyReaderNext(reader, 0);

        verifyNoInteractions(collector);
    }

    /**
     * Test 10: IOException during tuple reading.
     *
     * Verifies that nextTuple() handles IOException
     * internally and does not emit a tuple.
     */
    @Test
    void testNextTupleHandlesIOException() throws Exception {

        Object reader = createMockFileReader();

        configureReaderIOException(
                reader,
                new IOException("Simulated HDFS read failure"),
                new Path("/source/error.txt.inprogress")
        );

        setField("reader", reader);
        setField("collector", collector);
        setField("fileReadCompletely", false);
        setField("ackEnabled", false);

        assertDoesNotThrow(
                () -> spout.nextTuple(),
                "nextTuple() should handle IOException internally"
        );

        verifyReaderNext(reader, 1);

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField("tupleCounter"),
                "Failed reads should not increment the tuple counter"
        );
    }
}
