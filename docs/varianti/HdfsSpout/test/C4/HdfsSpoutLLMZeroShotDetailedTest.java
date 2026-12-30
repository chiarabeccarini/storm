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

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_04_ZeroShotDetailed, sulla variante C4.
// Conversazione completa in docs/llm-raw. Nessuna modifica a mano.

/**
 * Comprehensive JUnit 5 tests for HdfsSpout.open()
 * and HdfsSpout.nextTuple().
 *
 * The test class belongs to:
 * org.apache.storm.hdfs.spout.llm
 *
 * FileReader is package-private in:
 * org.apache.storm.hdfs.spout
 *
 * Therefore, FileReader is accessed through reflection.
 *
 * Test coverage:
 *
 * open():
 * - Valid, null, and empty configurations.
 * - Null context and null collector.
 * - Missing, malformed, and valid HDFS URIs.
 * - Missing, invalid, and valid reader types.
 * - Missing, existing, and invalid directories.
 * - Default lock directory.
 * - Setter precedence over configuration values.
 * - Optional configuration values.
 * - Commit frequency boundaries.
 * - Invalid numeric configuration.
 * - Acknowledgement configuration boundaries.
 * - Maximum outstanding and lock timeout boundaries.
 *
 * nextTuple():
 * - Normal tuple emission.
 * - Empty tuple emission.
 * - Default and named output streams.
 * - Tuple counter updates.
 * - Inflight tracking.
 * - Backpressure boundaries.
 * - Retry queue priority.
 * - Multiple retries.
 * - Completed reader state.
 * - IOException handling.
 * - Recovery after IOException.
 *
 * Only JUnit 5 and Mockito are used as test libraries.
 */
class HdfsSpoutLLMZeroShotDetailedTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;

    private final List<HdfsSpout> openedSpouts =
            new ArrayList<>();

    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId())
                .thenReturn("test-spout");
    }

    @AfterEach
    void tearDown() {
        for (HdfsSpout opened : openedSpouts) {
            opened.close();
        }

        openedSpouts.clear();
    }

    /**
     * Creates a valid configuration using the local filesystem.
     */
    private Map<String, Object> validConfig() {
        Map<String, Object> conf = new HashMap<>();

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

        conf.put(Config.TOPOLOGY_ACKER_EXECUTORS, 0);

        conf.put("hdfsspout.commit.count", 0);

        return conf;
    }

    /**
     * Opens a spout and registers it for cleanup.
     */
    private void openSuccessfully(
            HdfsSpout target,
            Map<String, Object> conf
    ) {
        target.open(conf, context, collector);
        openedSpouts.add(target);
    }

    /**
     * Finds a field in a class or its superclasses.
     */
    private Field findField(
            Class<?> type,
            String name
    ) throws NoSuchFieldException {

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

    /**
     * Reads a private field through reflection.
     */
    private Object getField(
            Object target,
            String name
    ) throws Exception {

        Field field = findField(
                target.getClass(),
                name
        );

        field.setAccessible(true);

        return field.get(target);
    }

    /**
     * Modifies a private field through reflection.
     */
    private void setField(
            Object target,
            String name,
            Object value
    ) throws Exception {

        Field field = findField(
                target.getClass(),
                name
        );

        field.setAccessible(true);
        field.set(target, value);
    }

    /**
     * Reader test harness.
     *
     * The mocked reader is stored as Object because FileReader
     * is not accessible from this test package.
     */
    private static class ReaderHarness {

        final Object reader;

        final Queue<Object> responses;

        final AtomicInteger nextCalls;

        ReaderHarness(
                Object reader,
                Queue<Object> responses,
                AtomicInteger nextCalls
        ) {
            this.reader = reader;
            this.responses = responses;
            this.nextCalls = nextCalls;
        }
    }

    /**
     * Creates and injects a mocked FileReader without referencing
     * the package-private FileReader type at compile time.
     *
     * The reader returns queued responses from next().
     *
     * A queued IOException is thrown when next() is invoked.
     *
     * An empty response queue represents a null result.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private ReaderHarness injectReader(
            HdfsSpout target,
            String fileName
    ) throws Exception {

        Class<?> readerClass = Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );

        Path filePath = new Path(
                tempDir.resolve(
                        fileName + ".inprogress"
                ).toString()
        );

        Queue<Object> responses =
                new ArrayDeque<>();

        AtomicInteger nextCalls =
                new AtomicInteger(0);

        Object readerMock = mock(
                (Class) readerClass,
                invocation -> {

                    String methodName =
                            invocation.getMethod().getName();

                    if ("next".equals(methodName)) {
                        nextCalls.incrementAndGet();

                        Object response = responses.poll();

                        if (response instanceof IOException) {
                            throw (IOException) response;
                        }

                        if (response instanceof RuntimeException) {
                            throw (RuntimeException) response;
                        }

                        return response;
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
                }
        );

        setField(target, "reader", readerMock);

        setField(
                target,
                "fileReadCompletely",
                false
        );

        return new ReaderHarness(
                readerMock,
                responses,
                nextCalls
        );
    }

    /**
     * Adds a response to a mocked reader.
     */
    private void addReaderResponse(
            ReaderHarness harness,
            Object response
    ) {
        harness.responses.add(response);
    }

    /**
     * Returns the number of next() calls.
     */
    private int readerNextCalls(
            ReaderHarness harness
    ) {
        return harness.nextCalls.get();
    }

    /**
     * TEST 1
     *
     * Equivalence classes:
     * - Valid configuration.
     * - Null configuration.
     * - Empty configuration.
     * - Null context.
     * - Null collector.
     *
     * A null collector is accepted by open() because the method
     * stores the supplied reference without validating it.
     *
     * The null-collector case must therefore pass null explicitly
     * to open(), rather than using openSuccessfully(), which always
     * supplies the shared non-null collector mock.
     */
    @Test
    void open_validAndInvalidParameters()
            throws Exception {

        Map<String, Object> valid = validConfig();

        assertDoesNotThrow(
                () -> openSuccessfully(spout, valid)
        );

        assertSame(
                collector,
                spout.getCollector()
        );

        assertEquals(
                "test-spout",
                getField(spout, "spoutId")
        );

        assertNotNull(
                getField(spout, "tracker")
        );

        assertNotNull(
                getField(spout, "inflight")
        );

        assertNotNull(
                getField(spout, "retryList")
        );

        assertTrue(
                ((Map<?, ?>) getField(
                        spout,
                        "inflight"
                )).isEmpty()
        );

        HdfsSpout nullConfigSpout =
                new HdfsSpout();

        assertThrows(
                NullPointerException.class,
                () -> nullConfigSpout.open(
                        null,
                        context,
                        collector
                )
        );

        HdfsSpout emptyConfigSpout =
                new HdfsSpout();

        assertThrows(
                IllegalStateException.class,
                () -> emptyConfigSpout.open(
                        Collections.emptyMap(),
                        context,
                        collector
                )
        );

        HdfsSpout nullContextSpout =
                new HdfsSpout();

        assertThrows(
                NullPointerException.class,
                () -> nullContextSpout.open(
                        validConfig(),
                        null,
                        collector
                )
        );

        /*
         * Corrected test:
         *
         * Explicitly pass null as the third argument to open().
         *
         * The previous version called openSuccessfully(), which
         * passed the non-null collector mock and caused the
         * assertNull() assertion to fail.
         */
        HdfsSpout nullCollectorSpout =
                new HdfsSpout();

        assertDoesNotThrow(
                () -> nullCollectorSpout.open(
                        validConfig(),
                        context,
                        null
                )
        );

        openedSpouts.add(nullCollectorSpout);

        assertNull(
                nullCollectorSpout.getCollector()
        );

        assertNotNull(
                getField(
                        nullCollectorSpout,
                        "tracker"
                )
        );

        assertEquals(
                "test-spout",
                getField(
                        nullCollectorSpout,
                        "spoutId"
                )
        );
    }

    /**
     * TEST 2
     *
     * Equivalence classes:
     * - Missing HDFS URI.
     * - Malformed HDFS URI.
     * - Missing reader type.
     * - Unsupported reader type.
     * - Valid reader type.
     */
    @Test
    void open_hdfsUriAndReaderTypeValidation() {

        Map<String, Object> missingUri =
                validConfig();

        missingUri.remove("hdfsspout.hdfs");

        IllegalStateException uriException =
                assertThrows(
                        IllegalStateException.class,
                        () -> new HdfsSpout().open(
                                missingUri,
                                context,
                                collector
                        )
                );

        assertTrue(
                uriException.getMessage().contains(
                        "HDFS Uri not set"
                )
        );

        Map<String, Object> malformedUri =
                validConfig();

        malformedUri.put(
                "hdfsspout.hdfs",
                "://invalid uri"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new HdfsSpout().open(
                        malformedUri,
                        context,
                        collector
                )
        );

        Map<String, Object> missingReader =
                validConfig();

        missingReader.remove(
                "hdfsspout.reader.type"
        );

        assertThrows(
                NullPointerException.class,
                () -> new HdfsSpout().open(
                        missingReader,
                        context,
                        collector
                )
        );

        Map<String, Object> invalidReader =
                validConfig();

        invalidReader.put(
                "hdfsspout.reader.type",
                "non.existent.Reader"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new HdfsSpout().open(
                        invalidReader,
                        context,
                        collector
                )
        );

        Map<String, Object> validReader =
                validConfig();

        validReader.put(
                "hdfsspout.reader.type",
                "TEXT"
        );

        HdfsSpout validSpout =
                new HdfsSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        validSpout,
                        validReader
                )
        );
    }

    /**
     * TEST 3
     *
     * Equivalence classes:
     * - Missing required directories.
     * - Existing directory.
     * - Nonexistent directory.
     * - Regular file used as directory.
     * - Missing optional lock directory.
     */
    @Test
    void open_directoryValidationAndCreation()
            throws Exception {

        String[] requiredKeys = {
                "hdfsspout.source.dir",
                "hdfsspout.archive.dir",
                "hdfsspout.badfiles.dir"
        };

        for (String key : requiredKeys) {

            Map<String, Object> conf =
                    validConfig();

            conf.remove(key);

            IllegalStateException exception =
                    assertThrows(
                            IllegalStateException.class,
                            () -> new HdfsSpout().open(
                                    conf,
                                    context,
                                    collector
                            )
                    );

            assertTrue(
                    exception.getMessage().contains(key)
            );
        }

        Map<String, Object> valid =
                validConfig();

        Files.createDirectories(
                tempDir.resolve("archive")
        );

        HdfsSpout validSpout =
                new HdfsSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        validSpout,
                        valid
                )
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

        java.nio.file.Path regularFile =
                tempDir.resolve("not-a-directory");

        Files.write(
                regularFile,
                new byte[]{1, 2, 3}
        );

        String[] validatedDirectoryKeys = {
                "hdfsspout.archive.dir",
                "hdfsspout.badfiles.dir",
                "hdfsspout.lock.dir"
        };

        for (String key : validatedDirectoryKeys) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    key,
                    regularFile.toString()
            );

            assertThrows(
                    IllegalStateException.class,
                    () -> new HdfsSpout().open(
                            conf,
                            context,
                            collector
                    )
            );
        }

        Map<String, Object> defaultLockConfig =
                validConfig();

        defaultLockConfig.remove(
                "hdfsspout.lock.dir"
        );

        HdfsSpout defaultLockSpout =
                new HdfsSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        defaultLockSpout,
                        defaultLockConfig
                )
        );

        assertNotNull(
                defaultLockSpout.getLockDirPath()
        );

        assertTrue(
                defaultLockSpout
                        .getLockDirPath()
                        .toString()
                        .startsWith(
                                tempDir.resolve("source")
                                        .toString()
                        )
        );
    }

    /**
     * TEST 4
     *
     * Equivalence classes:
     * - Setter configuration.
     * - Map configuration.
     * - Conflicting configuration values.
     * - Default optional settings.
     * - Explicit optional settings.
     */
    @Test
    void open_setterPrecedenceAndOptionalSettings()
            throws Exception {

        Map<String, Object> conf =
                validConfig();

        conf.put(
                "hdfsspout.hdfs",
                "invalid-map-uri"
        );

        conf.put(
                "hdfsspout.reader.type",
                "invalid.Reader"
        );

        conf.put(
                "hdfsspout.source.dir",
                tempDir.resolve("wrong-source")
                        .toString()
        );

        conf.put(
                "hdfsspout.archive.dir",
                tempDir.resolve("wrong-archive")
                        .toString()
        );

        conf.put(
                "hdfsspout.badfiles.dir",
                tempDir.resolve("wrong-bad")
                        .toString()
        );

        conf.put(
                "hdfsspout.lock.dir",
                tempDir.resolve("wrong-lock")
                        .toString()
        );

        conf.put(
                "hdfsspout.ignore.suffix",
                ".skip"
        );

        conf.put(
                "hdfsspout.clocks.insync",
                false
        );

        HdfsSpout configured =
                new HdfsSpout()
                        .setHdfsUri("file:///")
                        .setReaderType("text")
                        .setSourceDir(
                                tempDir.resolve("source")
                                        .toString()
                        )
                        .setArchiveDir(
                                tempDir.resolve("archive")
                                        .toString()
                        )
                        .setBadFilesDir(
                                tempDir.resolve("bad")
                                        .toString()
                        )
                        .setLockDir(
                                tempDir.resolve("locks")
                                        .toString()
                        );

        assertDoesNotThrow(
                () -> openSuccessfully(
                        configured,
                        conf
                )
        );

        assertEquals(
                "file:///",
                getField(configured, "hdfsUri")
        );

        assertEquals(
                "text",
                getField(configured, "readerType")
        );

        assertEquals(
                tempDir.resolve("source").toString(),
                getField(configured, "sourceDir")
        );

        assertEquals(
                tempDir.resolve("archive").toString(),
                getField(configured, "archiveDir")
        );

        assertEquals(
                tempDir.resolve("bad").toString(),
                getField(configured, "badFilesDir")
        );

        assertEquals(
                tempDir.resolve("locks").toString(),
                getField(configured, "lockDir")
        );

        assertEquals(
                ".skip",
                getField(configured, "ignoreSuffix")
        );

        assertEquals(
                false,
                getField(configured, "clocksInSync")
        );

        HdfsSpout defaultSpout =
                new HdfsSpout();

        openSuccessfully(
                defaultSpout,
                validConfig()
        );

        assertEquals(
                ".ignore",
                getField(defaultSpout, "ignoreSuffix")
        );

        assertEquals(
                true,
                getField(defaultSpout, "clocksInSync")
        );
    }

    /**
     * TEST 5
     *
     * Boundary values:
     * - Commit seconds: -1, 0, 1, 2.
     * - Commit count: -1, 0, 1.
     * - Malformed numeric values.
     *
     * Very large commit-second values are excluded because the
     * implementation multiplies the int value by 1000 before
     * scheduling the timer, which can overflow.
     */
    @Test
    void open_commitFrequencyBoundaryValues()
            throws Exception {

        for (int invalidValue : new int[]{-1, 0}) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    "hdfsspout.commit.sec",
                    invalidValue
            );

            IllegalArgumentException exception =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> new HdfsSpout().open(
                                    conf,
                                    context,
                                    collector
                            )
                    );

            assertTrue(
                    exception.getMessage().contains(
                            "hdfsspout.commit.sec"
                    )
            );
        }

        for (int validValue : new int[]{1, 2}) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    "hdfsspout.commit.sec",
                    validValue
            );

            HdfsSpout target =
                    new HdfsSpout();

            assertDoesNotThrow(
                    () -> openSuccessfully(
                            target,
                            conf
                    )
            );

            assertEquals(
                    validValue,
                    getField(
                            target,
                            "commitFrequencySec"
                    )
            );
        }

        for (int count : new int[]{-1, 0, 1}) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    "hdfsspout.commit.count",
                    count
            );

            HdfsSpout target =
                    new HdfsSpout();

            openSuccessfully(target, conf);

            assertEquals(
                    count,
                    getField(
                            target,
                            "commitFrequencyCount"
                    )
            );
        }

        String[] numericKeys = {
                "hdfsspout.commit.sec",
                "hdfsspout.commit.count",
                "hdfsspout.lock.timeout.sec",
                "hdfsspout.max.outstanding"
        };

        for (String key : numericKeys) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    key,
                    "not-a-number"
            );

            assertThrows(
                    NumberFormatException.class,
                    () -> new HdfsSpout().open(
                            conf,
                            context,
                            collector
                    )
            );
        }
    }

    /**
     * TEST 6
     *
     * Boundary values:
     * - Acker executors: absent, -1, 0, 1.
     * - Maximum outstanding: -1, 0, 1.
     * - Lock timeout: -1, 0, 1.
     * - Invalid acker count.
     */
    @Test
    void open_acknowledgementAndRuntimeBoundaries()
            throws Exception {

        Map<String, Object> absentAckers =
                validConfig();

        absentAckers.remove(
                Config.TOPOLOGY_ACKER_EXECUTORS
        );

        HdfsSpout defaultAckSpout =
                new HdfsSpout();

        openSuccessfully(
                defaultAckSpout,
                absentAckers
        );

        assertEquals(
                true,
                getField(
                        defaultAckSpout,
                        "ackEnabled"
                )
        );

        int[] ackerValues = {-1, 0, 1};

        boolean[] expectedAckModes = {
                false,
                false,
                true
        };

        for (int i = 0; i < ackerValues.length; i++) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    Config.TOPOLOGY_ACKER_EXECUTORS,
                    ackerValues[i]
            );

            HdfsSpout target =
                    new HdfsSpout();

            openSuccessfully(target, conf);

            assertEquals(
                    expectedAckModes[i],
                    getField(
                            target,
                            "ackEnabled"
                    )
            );
        }

        for (int value : new int[]{-1, 0, 1}) {

            Map<String, Object> conf =
                    validConfig();

            conf.put(
                    "hdfsspout.max.outstanding",
                    value
            );

            conf.put(
                    "hdfsspout.lock.timeout.sec",
                    value
            );

            HdfsSpout target =
                    new HdfsSpout();

            openSuccessfully(target, conf);

            assertEquals(
                    value,
                    getField(
                            target,
                            "maxOutstanding"
                    )
            );

            assertEquals(
                    value,
                    getField(
                            target,
                            "lockTimeoutSec"
                    )
            );
        }

        Map<String, Object> invalidAckers =
                validConfig();

        invalidAckers.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                "invalid"
        );

        assertThrows(
                NumberFormatException.class,
                () -> new HdfsSpout().open(
                        invalidAckers,
                        context,
                        collector
                )
        );
    }

    /**
     * TEST 7
     *
     * Equivalence classes:
     * - Nonempty tuple.
     * - Empty tuple.
     * - Default output stream.
     * - Named output stream.
     * - Acknowledgements disabled.
     *
     * Verifies tuple emission, tuple counting,
     * and inflight tracking.
     */
    @Test
    void nextTuple_emitsTuplesAndUpdatesState()
            throws Exception {

        openSuccessfully(
                spout,
                validConfig()
        );

        ReaderHarness reader =
                injectReader(
                        spout,
                        "data.txt"
                );

        List<Object> firstTuple =
                Arrays.asList("alpha", 10);

        List<Object> emptyTuple =
                Collections.emptyList();

        addReaderResponse(
                reader,
                firstTuple
        );

        addReaderResponse(
                reader,
                emptyTuple
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        verify(collector, times(1)).emit(
                eq(firstTuple),
                any()
        );

        assertEquals(
                1,
                readerNextCalls(reader)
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
                ((Map<?, ?>) getField(
                        spout,
                        "inflight"
                )).size()
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        verify(collector, times(1)).emit(
                eq(emptyTuple),
                any()
        );

        assertEquals(
                2,
                readerNextCalls(reader)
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
                ((Map<?, ?>) getField(
                        spout,
                        "inflight"
                )).size()
        );

        HdfsSpout namedStreamSpout =
                new HdfsSpout()
                        .withOutputStream(
                                "custom-stream"
                        );

        openSuccessfully(
                namedStreamSpout,
                validConfig()
        );

        ReaderHarness namedReader =
                injectReader(
                        namedStreamSpout,
                        "named.txt"
                );

        List<Object> namedTuple =
                Collections.singletonList(
                        "named-data"
                );

        addReaderResponse(
                namedReader,
                namedTuple
        );

        clearInvocations(collector);

        assertDoesNotThrow(
                namedStreamSpout::nextTuple
        );

        verify(collector).emit(
                eq("custom-stream"),
                eq(namedTuple),
                any()
        );

        assertEquals(
                1,
                readerNextCalls(namedReader)
        );

        assertEquals(
                1L,
                getField(
                        namedStreamSpout,
                        "tupleCounter"
                )
        );
    }

    /**
     * TEST 8
     *
     * Equivalence classes:
     * - Acknowledgements enabled.
     * - Outstanding count below the limit.
     * - Outstanding count equal to the limit.
     * - Outstanding count above the limit.
     * - Acknowledgements disabled.
     *
     * Verifies backpressure behavior.
     */
    @Test
    void nextTuple_respectsMaximumOutstandingBoundary()
            throws Exception {

        Map<String, Object> conf =
                validConfig();

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                "hdfsspout.max.outstanding",
                1
        );

        openSuccessfully(spout, conf);

        ReaderHarness reader =
                injectReader(
                        spout,
                        "backpressure.txt"
                );

        List<Object> firstTuple =
                Collections.singletonList(
                        "first"
                );

        addReaderResponse(
                reader,
                firstTuple
        );

        // Tracker size is initially zero.
        // Zero is below the maximum outstanding limit of one.
        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                1,
                readerNextCalls(reader)
        );

        verify(collector).emit(
                eq(firstTuple),
                any()
        );

        assertEquals(
                1L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        // Set maximum outstanding to zero.
        // The tracker size is now equal to the limit.
        setField(
                spout,
                "maxOutstanding",
                0
        );

        clearInvocations(collector);

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                1,
                readerNextCalls(reader)
        );

        verifyNoInteractions(collector);

        // Negative maximum outstanding:
        // tracker size is greater than the configured limit.
        setField(
                spout,
                "maxOutstanding",
                -1
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                1,
                readerNextCalls(reader)
        );

        verifyNoInteractions(collector);

        // Disabling acknowledgements bypasses backpressure.
        setField(
                spout,
                "ackEnabled",
                false
        );

        setField(
                spout,
                "maxOutstanding",
                0
        );

        List<Object> secondTuple =
                Collections.singletonList(
                        "second"
                );

        addReaderResponse(
                reader,
                secondTuple
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                2,
                readerNextCalls(reader)
        );

        verify(collector).emit(
                eq(secondTuple),
                any()
        );

        assertEquals(
                2L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );
    }

    /**
     * TEST 9
     *
     * Equivalence classes:
     * - Empty retry queue.
     * - Nonempty retry queue.
     * - Multiple queued retries.
     * - Retry queue takes precedence over backpressure.
     *
     * Verifies that retries preserve message identifiers
     * and do not increment the tuple counter.
     */
    @Test
    void nextTuple_prioritizesRetries()
            throws Exception {

        Map<String, Object> conf =
                validConfig();

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                "hdfsspout.max.outstanding",
                10
        );

        openSuccessfully(spout, conf);

        ReaderHarness reader =
                injectReader(
                        spout,
                        "retry.txt"
                );

        List<Object> first =
                Collections.singletonList(
                        "first"
                );

        List<Object> second =
                Collections.singletonList(
                        "second"
                );

        addReaderResponse(reader, first);
        addReaderResponse(reader, second);

        spout.nextTuple();
        spout.nextTuple();

        assertEquals(
                2,
                readerNextCalls(reader)
        );

        @SuppressWarnings("unchecked")
        Map<Object, List<Object>> inflight =
                (Map<Object, List<Object>>) getField(
                        spout,
                        "inflight"
                );

        assertEquals(
                2,
                inflight.size()
        );

        Object firstId = null;
        Object secondId = null;

        for (Map.Entry<Object, List<Object>> entry
                : inflight.entrySet()) {

            if (entry.getValue().equals(first)) {
                firstId = entry.getKey();
            }

            if (entry.getValue().equals(second)) {
                secondId = entry.getKey();
            }
        }

        assertNotNull(firstId);
        assertNotNull(secondId);

        spout.fail(firstId);
        spout.fail(secondId);

        assertEquals(
                0,
                inflight.size()
        );

        // Force backpressure for new tuples.
        setField(
                spout,
                "maxOutstanding",
                0
        );

        clearInvocations(collector);

        assertDoesNotThrow(
                spout::nextTuple
        );

        verify(collector).emit(
                eq(first),
                eq(firstId)
        );

        assertEquals(
                2,
                readerNextCalls(reader)
        );

        assertEquals(
                2L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        verify(collector).emit(
                eq(second),
                eq(secondId)
        );

        assertEquals(
                2,
                readerNextCalls(reader)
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
                inflight.size()
        );

        // Retry queue is now empty.
        // Backpressure must prevent new reads.
        clearInvocations(collector);

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                2,
                readerNextCalls(reader)
        );

        verifyNoInteractions(collector);
    }

    /**
     * TEST 10
     *
     * Equivalence classes:
     * - Reader marked complete.
     * - Reader throws IOException.
     * - Reader recovers after IOException.
     * - No tuple emitted during an error.
     *
     * Verifies safe error handling and state preservation.
     */
    @Test
    void nextTuple_completedReaderAndIOExceptionRecovery()
            throws Exception {

        openSuccessfully(
                spout,
                validConfig()
        );

        ReaderHarness reader =
                injectReader(
                        spout,
                        "error.txt"
                );

        // Completed-reader state.
        setField(
                spout,
                "fileReadCompletely",
                true
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                0,
                readerNextCalls(reader)
        );

        verifyNoInteractions(collector);

        assertEquals(
                0L,
                getField(
                        spout,
                        "tupleCounter"
                )
        );

        // Active reader with IOException.
        setField(
                spout,
                "fileReadCompletely",
                false
        );

        addReaderResponse(
                reader,
                new IOException(
                        "Simulated read failure"
                )
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                1,
                readerNextCalls(reader)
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
                ((Map<?, ?>) getField(
                        spout,
                        "inflight"
                )).size()
        );

        // The IOException branch preserves the reader.
        assertSame(
                reader.reader,
                getField(
                        spout,
                        "reader"
                )
        );

        // Simulate successful reading on the next invocation.
        List<Object> recoveredTuple =
                Collections.singletonList(
                        "recovered"
                );

        addReaderResponse(
                reader,
                recoveredTuple
        );

        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                2,
                readerNextCalls(reader)
        );

        verify(collector).emit(
                eq(recoveredTuple),
                any()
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
                ((Map<?, ?>) getField(
                        spout,
                        "inflight"
                )).size()
        );
    }
}
// ###Test END##
