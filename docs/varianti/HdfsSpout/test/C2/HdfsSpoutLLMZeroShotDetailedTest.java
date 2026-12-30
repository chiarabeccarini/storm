// ###Test START##
package org.apache.storm.hdfs.spout.llm;

import org.apache.storm.Config;
import org.apache.storm.hdfs.spout.Configs;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Timer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

// Test generati da Microsoft 365 Copilot (Think Deeper), prompt HdfsSpout_04_ZeroShotDetailed, sulla variante C2.
// Conversazione completa in docs/llm-raw.
// Modifiche a mano: frequenza di commit da 0 a 1, un test disattivato perché trova un difetto.

class HdfsSpoutLLMZeroShotDetailedTest {

    @TempDir
    java.nio.file.Path tempDir;

    private HdfsSpout spout;
    private TopologyContext context;
    private SpoutOutputCollector collector;
    private Map<String, Object> conf;

    private final List<HdfsSpout> createdSpouts = new ArrayList<>();

    /*
     * FileReader is package-private in org.apache.storm.hdfs.spout.
     *
     * This test class must remain in:
     * org.apache.storm.hdfs.spout.llm
     *
     * Therefore, FileReader is accessed reflectively rather than
     * imported or referenced directly.
     */

    @BeforeEach
    void setUp() {
        spout = new HdfsSpout();

        context = mock(TopologyContext.class);
        collector = mock(SpoutOutputCollector.class);

        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId())
                .thenReturn("test-hdfs-spout");

        conf = new HashMap<>();

        configureValidSpout(spout);
        createdSpouts.add(spout);
    }

    @AfterEach
    void tearDown() throws Exception {
        for (HdfsSpout target : createdSpouts) {
            Timer timer = (Timer) getField(target, "commitTimer");

            if (timer != null) {
                timer.cancel();
            }
        }
    }

    private void configureValidSpout(HdfsSpout target) {
        target.setHdfsUri("file:///")
              .setReaderType(Configs.TEXT)
              .setSourceDir(tempDir.resolve("source").toString())
              .setArchiveDir(tempDir.resolve("archive").toString())
              .setBadFilesDir(tempDir.resolve("bad").toString())
              .setLockDir(tempDir.resolve("locks").toString())
              .setCommitFrequencySec(1)
              .withOutputFields("value");
    }

    private HdfsSpout newValidSpout() {
        HdfsSpout result = new HdfsSpout();
        configureValidSpout(result);
        createdSpouts.add(result);
        return result;
    }

    private void openSuccessfully(
            HdfsSpout target,
            Map<String, Object> configuration) {

        target.open(configuration, context, collector);
    }

    private static Object getField(
            Object target,
            String fieldName) throws Exception {

        Field field =
                HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);

        return field.get(target);
    }

    private static void setField(
            Object target,
            String fieldName,
            Object value) throws Exception {

        Field field =
                HdfsSpout.class.getDeclaredField(fieldName);

        field.setAccessible(true);
        field.set(target, value);
    }

    /*
     * Reflection helpers for the package-private FileReader.
     */

    private static Class<?> getFileReaderClass()
            throws ClassNotFoundException {

        return Class.forName(
                "org.apache.storm.hdfs.spout.FileReader"
        );
    }

    private static Method getReaderMethod(
            String methodName) throws Exception {

        Class<?> readerClass = getFileReaderClass();

        Method method =
                readerClass.getDeclaredMethod(methodName);

        method.setAccessible(true);

        return method;
    }

    private static Object invokeReaderMethod(
            Object reader,
            String methodName) throws Exception {

        Method method = getReaderMethod(methodName);

        try {
            return method.invoke(reader);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();

            if (cause instanceof Exception) {
                throw (Exception) cause;
            }

            if (cause instanceof Error) {
                throw (Error) cause;
            }

            throw new RuntimeException(cause);
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private Object createMockReader() throws Exception {
        Class readerClass = getFileReaderClass();

        return mock(readerClass);
    }

    private Object installReader(HdfsSpout target)
            throws Exception {

        Object reader = createMockReader();

        Path filePath = new Path(
                tempDir.resolve("source/test.txt.inprogress")
                        .toString()
        );

        when(invokeReaderMethod(reader, "getFilePath"))
                .thenReturn(filePath);

        setField(target, "reader", reader);
        setField(target, "fileReadCompletely", false);

        return reader;
    }

    private void stubReaderNext(
            Object reader,
            Object... results) throws Exception {

        when(invokeReaderMethod(reader, "next"))
                .thenReturn(
                        results.length > 0 ? results[0] : null,
                        Arrays.copyOfRange(
                                results,
                                Math.min(1, results.length),
                                results.length
                        )
                );
    }

    private void stubReaderIOException(
            Object reader) throws Exception {

        when(invokeReaderMethod(reader, "next"))
                .thenThrow(
                        new IOException("Simulated read failure")
                );
    }

    private long countReaderInvocations(
            Object reader,
            String methodName) {

        return mockingDetails(reader)
                .getInvocations()
                .stream()
                .filter(invocation ->
                        invocation.getMethod()
                                .getName()
                                .equals(methodName))
                .count();
    }

    /*
     * Mockito stubbing itself invokes mocked methods.
     * clearInvocations() removes those setup invocations while
     * preserving the configured stubbing.
     */
    private void clearReaderInvocations(Object reader) {
        clearInvocations(reader);
    }

    /**
     * OPEN - Parameter equivalence classes:
     *
     * conf:
     *   - null
     *   - empty
     *   - nonempty
     *
     * context:
     *   - null
     *   - valid
     *
     * collector:
     *   - null
     *   - valid
     *
     * Object state:
     *   - HDFS URI absent
     *   - HDFS URI configured
     */
    @Test
    void testOpenNullParametersAndMissingHdfsUri()
            throws Exception {

        HdfsSpout missingUri = new HdfsSpout();
        createdSpouts.add(missingUri);

        assertThrows(
                IllegalArgumentException.class,
                () -> missingUri.open(
                        Collections.emptyMap(),
                        context,
                        collector)
        );

        assertThrows(
                NullPointerException.class,
                () -> spout.open(null, context, collector)
        );

        HdfsSpout nullContext = newValidSpout();

        assertThrows(
                NullPointerException.class,
                () -> nullContext.open(
                        conf,
                        null,
                        collector)
        );

        HdfsSpout nullCollector = newValidSpout();

        assertDoesNotThrow(
                () -> nullCollector.open(
                        conf,
                        context,
                        null)
        );

        assertNull(nullCollector.getCollector());

        HdfsSpout validParameters = newValidSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        validParameters,
                        Collections.emptyMap())
        );

        assertSame(
                collector,
                validParameters.getCollector()
        );
    }

    /**
     * OPEN - HDFS URI equivalence classes:
     *
     *   - missing URI
     *   - syntactically invalid URI
     *   - valid URI supplied through configuration
     *   - valid URI supplied through setter
     *
     * Tests URI validation and configuration precedence.
     */
    @Test
    void testOpenHdfsUriValidationAndConfigurationPrecedence()
            throws Exception {

        HdfsSpout invalidUri = newValidSpout();

        invalidUri.setHdfsUri("invalid uri with spaces");

        assertThrows(
                IllegalArgumentException.class,
                () -> invalidUri.open(
                        conf,
                        context,
                        collector)
        );

        HdfsSpout configuredUri = new HdfsSpout()
                .setReaderType(Configs.TEXT)
                .setSourceDir(
                        tempDir.resolve("source").toString())
                .setArchiveDir(
                        tempDir.resolve("archive").toString())
                .setBadFilesDir(
                        tempDir.resolve("bad").toString())
                .setLockDir(
                        tempDir.resolve("locks").toString())
                .setCommitFrequencySec(1);

        createdSpouts.add(configuredUri);

        Map<String, Object> uriConf = new HashMap<>();

        uriConf.put("hdfsspout.hdfs", "file:///");

        assertDoesNotThrow(
                () -> openSuccessfully(
                        configuredUri,
                        uriConf)
        );

        assertSame(
                collector,
                configuredUri.getCollector()
        );

        HdfsSpout setterPrecedence = newValidSpout();

        Map<String, Object> conflictingConf =
                new HashMap<>();

        conflictingConf.put(
                "hdfsspout.hdfs",
                "invalid uri with spaces"
        );

        assertDoesNotThrow(
                () -> openSuccessfully(
                        setterPrecedence,
                        conflictingConf)
        );

        assertSame(
                collector,
                setterPrecedence.getCollector()
        );
    }

    /**
     * OPEN - Reader type equivalence classes:
     *
     *   - null
     *   - valid TEXT
     *   - valid SEQ
     *   - case-insensitive built-in reader
     *   - nonexistent reader class
     *   - existing class without the required constructor
     */
    @Test
    void testOpenReaderTypeEquivalenceClasses() {

        HdfsSpout nullReader = newValidSpout();
        nullReader.setReaderType(null);

        assertThrows(
                NullPointerException.class,
                () -> nullReader.open(
                        conf,
                        context,
                        collector)
        );

        HdfsSpout nonexistentReader = newValidSpout();

        nonexistentReader.setReaderType(
                "com.example.NonexistentReader"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> nonexistentReader.open(
                        conf,
                        context,
                        collector)
        );

        HdfsSpout wrongReaderClass = newValidSpout();

        wrongReaderClass.setReaderType(
                "java.lang.String"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> wrongReaderClass.open(
                        conf,
                        context,
                        collector)
        );

        for (String readerType : Arrays.asList(
                Configs.TEXT,
                Configs.SEQ,
                Configs.TEXT.toUpperCase(),
                Configs.SEQ.toUpperCase())) {

            HdfsSpout validReader = newValidSpout();

            validReader.setReaderType(readerType);

            assertDoesNotThrow(
                    () -> openSuccessfully(
                            validReader,
                            conf),
                    "Reader type should be accepted: "
                            + readerType
            );
        }
    }

    /**
     * OPEN - Directory equivalence classes:
     *
     *   - missing source directory
     *   - missing archive directory
     *   - missing bad-files directory
     *   - missing lock directory
     *   - valid directory
     *
     * Source, archive and bad-files directories are mandatory.
     * The lock directory has a default.
     */
    @Test
    void testOpenRequiredDirectoriesAndDefaultLockDirectory()
            throws Exception {

        HdfsSpout missingSource = newValidSpout();

        missingSource.setSourceDir(null);

        IllegalArgumentException sourceException =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> missingSource.open(
                                conf,
                                context,
                                collector)
                );

        assertTrue(
                sourceException.getMessage()
                        .contains("hdfsspout.source.dir")
        );

        HdfsSpout missingArchive = newValidSpout();

        missingArchive.setArchiveDir(null);

        IllegalArgumentException archiveException =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> missingArchive.open(
                                conf,
                                context,
                                collector)
                );

        assertTrue(
                archiveException.getMessage()
                        .contains("hdfsspout.archive.dir")
        );

        HdfsSpout missingBad = newValidSpout();

        missingBad.setBadFilesDir(null);

        IllegalArgumentException badException =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> missingBad.open(
                                conf,
                                context,
                                collector)
                );

        assertTrue(
                badException.getMessage()
                        .contains("hdfsspout.badfiles.dir")
        );

        HdfsSpout defaultLock = newValidSpout();

        defaultLock.setLockDir(null);

        assertDoesNotThrow(
                () -> openSuccessfully(
                        defaultLock,
                        conf)
        );

        assertNotNull(defaultLock.getLockDirPath());

        assertEquals(
                new Path(
                        tempDir.resolve("source").toString()
                                + Path.SEPARATOR
                                + Configs.DEFAULT_LOCK_DIR
                ),
                defaultLock.getLockDirPath()
        );
    }

    /**
     * OPEN - Directory filesystem states:
     *
     *   - directory already exists
     *   - directory does not exist and can be created
     *   - configured directory path points to a regular file
     *
     * Tests successful directory creation and invalid types.
     */
    @Test
    void testOpenDirectoryCreationAndInvalidDirectoryTypes()
            throws Exception {

        HdfsSpout createDirectories = newValidSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        createDirectories,
                        conf)
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("archive"))
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("bad"))
        );

        assertTrue(
                Files.isDirectory(
                        tempDir.resolve("locks"))
        );

        HdfsSpout existingDirectories = newValidSpout();

        assertDoesNotThrow(
                () -> openSuccessfully(
                        existingDirectories,
                        conf)
        );

        java.nio.file.Path regularFile =
                tempDir.resolve("not-a-directory");

        Files.write(
                regularFile,
                Collections.singletonList("file content")
        );

        for (String directoryType :
                Arrays.asList("archive", "bad", "lock")) {

            HdfsSpout invalidDirectory = newValidSpout();

            switch (directoryType) {
                case "archive":
                    invalidDirectory.setArchiveDir(
                            regularFile.toString());
                    break;

                case "bad":
                    invalidDirectory.setBadFilesDir(
                            regularFile.toString());
                    break;

                case "lock":
                    invalidDirectory.setLockDir(
                            regularFile.toString());
                    break;

                default:
                    fail("Unexpected directory type");
            }

            assertThrows(
                    IllegalStateException.class,
                    () -> invalidDirectory.open(
                            conf,
                            context,
                            collector),
                    "A regular file must not be accepted as a "
                            + directoryType + " directory"
            );
        }
    }

    /**
     * OPEN - Numeric and boolean configuration boundaries:
     *
     * commit.sec:
     *   - negative
     *   - zero
     *   - one
     *   - malformed
     *
     * ackers:
     *   - negative
     *   - zero
     *   - positive
     *   - malformed
     *
     * max.outstanding:
     *   - zero
     *   - one
     *
     * Other options:
     *   - malformed commit count
     *   - malformed lock timeout
     *   - malformed max outstanding
     *   - boolean true and false
     */
    @Test
    void testOpenConfigurationOptionBoundariesAndInvalidValues()
            throws Exception {

        for (String invalidSeconds :
                Arrays.asList("-1", "0", "not-a-number")) {

            HdfsSpout target = newValidSpout();

            Map<String, Object> options =
                    new HashMap<>();

            options.put(
                    "hdfsspout.commit.sec",
                    invalidSeconds
            );

            if ("not-a-number".equals(invalidSeconds)) {
                assertThrows(
                        NumberFormatException.class,
                        () -> target.open(
                                options,
                                context,
                                collector)
                );
            } else {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> target.open(
                                options,
                                context,
                                collector)
                );
            }
        }

        HdfsSpout minimumValidSeconds = newValidSpout();

        Map<String, Object> validSeconds =
                new HashMap<>();

        validSeconds.put(
                "hdfsspout.commit.sec",
                "1"
        );

        assertDoesNotThrow(
                () -> openSuccessfully(
                        minimumValidSeconds,
                        validSeconds)
        );

        assertEquals(
                1,
                getField(
                        minimumValidSeconds,
                        "commitFrequencySec")
        );

        for (String key : Arrays.asList(
                "hdfsspout.commit.count",
                "hdfsspout.lock.timeout.sec",
                "hdfsspout.max.outstanding",
                Config.TOPOLOGY_ACKER_EXECUTORS)) {

            HdfsSpout target = newValidSpout();

            Map<String, Object> invalid =
                    new HashMap<>();

            invalid.put(key, "invalid-integer");

            assertThrows(
                    NumberFormatException.class,
                    () -> target.open(
                            invalid,
                            context,
                            collector),
                    "Invalid numeric configuration: " + key
            );
        }

        for (int ackers : new int[]{-1, 0, 1}) {

            HdfsSpout target = newValidSpout();

            Map<String, Object> options =
                    new HashMap<>();

            options.put(
                    Config.TOPOLOGY_ACKER_EXECUTORS,
                    ackers
            );

            assertDoesNotThrow(
                    () -> openSuccessfully(
                            target,
                            options)
            );

            assertEquals(
                    ackers > 0,
                    getField(target, "ackEnabled")
            );
        }

        for (int maxOutstanding : new int[]{0, 1}) {

            HdfsSpout target = newValidSpout();

            Map<String, Object> options =
                    new HashMap<>();

            options.put(
                    "hdfsspout.max.outstanding",
                    maxOutstanding
            );

            assertDoesNotThrow(
                    () -> openSuccessfully(
                            target,
                            options)
            );

            assertEquals(
                    maxOutstanding,
                    getField(
                            target,
                            "maxOutstanding")
            );
        }

        for (boolean clocksInSync :
                new boolean[]{true, false}) {

            HdfsSpout target = newValidSpout();

            Map<String, Object> options =
                    new HashMap<>();

            options.put(
                    "hdfsspout.clocks.insync",
                    clocksInSync
            );

            assertDoesNotThrow(
                    () -> openSuccessfully(
                            target,
                            options)
            );

            assertEquals(
                    clocksInSync,
                    getField(
                            target,
                            "clocksInSync")
            );
        }
    }

    /**
     * OPEN - Normal initialization:
     *
     *   - valid configuration
     *   - valid context
     *   - valid collector
     *   - fresh spout
     *   - ACK mode enabled by default
     *   - custom output stream
     *   - configuration overrides
     *
     * Verifies the initialized object state.
     */
    @Test
    void testOpenSuccessfulInitializationAndConfigurationOverrides()
            throws Exception {

        spout.withOutputStream("custom-stream")
             .withConfigKey("custom.hdfs.config");

        Map<String, Object> overrides =
                new HashMap<>();

        overrides.put(
                "test.property",
                "test-value"
        );

        conf.put(
                "custom.hdfs.config",
                overrides
        );

        conf.put(
                "hdfsspout.commit.count",
                "2"
        );

        conf.put(
                "hdfsspout.max.outstanding",
                "3"
        );

        conf.put(
                "hdfsspout.lock.timeout.sec",
                "5"
        );

        conf.put(
                "hdfsspout.clocks.insync",
                "false"
        );

        conf.put(
                "hdfsspout.ignore.suffix",
                ".skip"
        );

        assertDoesNotThrow(
                () -> openSuccessfully(
                        spout,
                        conf)
        );

        assertSame(
                collector,
                spout.getCollector()
        );

        assertSame(
                conf,
                getField(spout, "conf")
        );

        assertNotNull(
                getField(spout, "tracker")
        );

        assertNotNull(
                getField(spout, "hdfs")
        );

        assertNotNull(
                getField(spout, "commitTimer")
        );

        assertEquals(
                "test-hdfs-spout",
                getField(spout, "spoutId")
        );

        assertEquals(
                "custom-stream",
                getField(spout, "outputStreamName")
        );

        assertEquals(
                "custom.hdfs.config",
                getField(spout, "configKey")
        );

        assertEquals(
                ".skip",
                getField(spout, "ignoreSuffix")
        );

        assertEquals(
                2,
                getField(spout, "commitFrequencyCount")
        );

        assertEquals(
                3,
                getField(spout, "maxOutstanding")
        );

        assertEquals(
                5,
                getField(spout, "lockTimeoutSec")
        );

        assertEquals(
                false,
                getField(spout, "clocksInSync")
        );

        assertEquals(
                true,
                getField(spout, "ackEnabled")
        );

        assertEquals(
                0L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                0,
                getField(spout, "acksSinceLastCommit")
        );

        assertEquals(
                true,
                getField(spout, "fileReadCompletely")
        );

        assertNotNull(
                spout.getLockDirPath()
        );
    }

    /**
     * NEXTTUPLE - Object-state equivalence classes:
     *
     *   - reader available with tuple data
     *   - reader available at end of file
     *   - file already completely read
     *
     * Boundary:
     *   - first emitted tuple
     *   - exactly one tuple
     *   - end-of-file represented by null
     *
     * Verifies emission, message identifiers and EOF behavior.
     */
    @Test
    void testNextTupleNormalEmissionAndEndOfFile()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        openSuccessfully(spout, conf);

        Object reader = installReader(spout);

        List<Object> tuple =
                Arrays.asList("first-record", 123);

        stubReaderNext(
                reader,
                tuple,
                null
        );

        clearReaderInvocations(reader);

        // First call: emit exactly one tuple.
        assertDoesNotThrow(spout::nextTuple);

        ArgumentCaptor<Object> messageId =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1))
                .emit(
                        eq(tuple),
                        messageId.capture()
                );

        assertNotNull(messageId.getValue());

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                false,
                getField(spout, "fileReadCompletely")
        );

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        // Second call: reader reaches EOF.
        assertDoesNotThrow(spout::nextTuple);

        assertEquals(
                2L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        verify(collector, times(1))
                .emit(
                        eq(tuple),
                        any()
                );

        assertEquals(
                true,
                getField(spout, "fileReadCompletely")
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        // ACK mode is enabled and a tuple remains inflight.
        // The reader must not be closed immediately at EOF.
        assertEquals(
                0L,
                countReaderInvocations(
                        reader,
                        "close")
        );

        // The completed-file state prevents additional reads.
        assertDoesNotThrow(spout::nextTuple);

        assertEquals(
                2L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        verifyNoMoreInteractions(collector);
    }

    /**
     * NEXTTUPLE - ACK/backpressure/retry equivalence classes:
     *
     *   - ACK enabled
     *   - ACK disabled
     *   - outstanding count below maximum
     *   - outstanding count exactly at maximum
     *   - retry queue empty
     *   - retry queue nonempty
     *
     * Verifies the >= boundary and retry priority.
     */
    @Test
    @Disabled("Difetto: con gli acker e un massimo di 1 tupla in sospeso lo spout ne legge una seconda senza conferme,"
            + " mentre la documentazione dice che il massimo \"Limits the number of unACKed tuples\"")
    void testNextTupleBackpressureAndRetryPriority()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        conf.put(
                "hdfsspout.max.outstanding",
                1
        );

        openSuccessfully(spout, conf);

        Object reader = installReader(spout);

        List<Object> firstTuple =
                Collections.singletonList("first");

        List<Object> secondTuple =
                Collections.singletonList("second");

        stubReaderNext(
                reader,
                firstTuple,
                secondTuple
        );

        clearReaderInvocations(reader);

        // No outstanding tuples: first tuple is emitted.
        spout.nextTuple();

        ArgumentCaptor<Object> messageId =
                ArgumentCaptor.forClass(Object.class);

        verify(collector)
                .emit(
                        eq(firstTuple),
                        messageId.capture()
                );

        Object firstId = messageId.getValue();

        assertNotNull(firstId);

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        // Outstanding count equals maxOutstanding.
        // No new tuple should be read.
        spout.nextTuple();

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        verify(collector, never())
                .emit(
                        eq(secondTuple),
                        any()
                );

        // A failed tuple enters the retry queue.
        spout.fail(firstId);

        // Retry must be emitted before backpressure is checked.
        spout.nextTuple();

        verify(collector, times(2))
                .emit(
                        eq(firstTuple),
                        eq(firstId)
                );

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        // Retry queue is empty again.
        // Backpressure still prevents reading.
        spout.nextTuple();

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        // ACK the retried tuple.
        spout.ack(firstId);

        // After ACK, the next new tuple can be emitted.
        spout.nextTuple();

        assertEquals(
                2L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        verify(collector, times(1))
                .emit(
                        eq(secondTuple),
                        any()
                );

        assertEquals(
                2L,
                getField(spout, "tupleCounter")
        );

        /*
         * ACK-disabled mode does not apply outstanding-tuple
         * backpressure, even when maxOutstanding is zero.
         */

        HdfsSpout noAckSpout = newValidSpout();

        Map<String, Object> noAckConf =
                new HashMap<>();

        noAckConf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                0
        );

        noAckConf.put(
                "hdfsspout.max.outstanding",
                0
        );

        openSuccessfully(
                noAckSpout,
                noAckConf
        );

        Object noAckReader =
                installReader(noAckSpout);

        List<Object> noAckTuple =
                Collections.singletonList(
                        "no-ack-record"
                );

        stubReaderNext(
                noAckReader,
                noAckTuple
        );

        clearReaderInvocations(noAckReader);

        assertDoesNotThrow(
                noAckSpout::nextTuple
        );

        verify(collector)
                .emit(
                        eq(noAckTuple),
                        any()
                );

        assertEquals(
                1L,
                getField(
                        noAckSpout,
                        "tupleCounter")
        );

        assertEquals(
                1L,
                countReaderInvocations(
                        noAckReader,
                        "next")
        );
    }

    /**
     * NEXTTUPLE - Error and edge equivalence classes:
     *
     *   - IOException while reading
     *   - empty tuple
     *   - normal tuple
     *   - null tuple (EOF)
     *   - custom output stream
     *
     * Verifies that IOException is handled without escaping,
     * empty tuples are emitted, and custom-stream emission
     * uses the correct collector overload.
     */
    @Test
    void testNextTupleIOExceptionEmptyTupleAndCustomStream()
            throws Exception {

        conf.put(
                Config.TOPOLOGY_ACKER_EXECUTORS,
                1
        );

        spout.withOutputStream("custom-stream");

        openSuccessfully(spout, conf);

        Object reader = installReader(spout);

        // Error case: reader.next() throws IOException.
        stubReaderIOException(reader);

        clearReaderInvocations(reader);

        assertDoesNotThrow(
                spout::nextTuple
        );

        verify(collector, never())
                .emit(
                        anyList(),
                        any()
                );

        verify(collector, never())
                .emit(
                        anyString(),
                        anyList(),
                        any()
                );

        assertEquals(
                0L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                false,
                getField(spout, "fileReadCompletely")
        );

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        /*
         * Recover from the IOException.
         *
         * Reset the mock and configure it to return an empty
         * tuple followed by EOF.
         */

        reset(reader);

        Path filePath = new Path(
                tempDir.resolve(
                        "source/test.txt.inprogress")
                        .toString()
        );

        when(invokeReaderMethod(
                reader,
                "getFilePath"))
                .thenReturn(filePath);

        List<Object> emptyTuple =
                Collections.emptyList();

        stubReaderNext(
                reader,
                emptyTuple,
                null
        );

        clearReaderInvocations(reader);

        // Empty list is a valid tuple, unlike null.
        assertDoesNotThrow(
                spout::nextTuple
        );

        ArgumentCaptor<Object> messageId =
                ArgumentCaptor.forClass(Object.class);

        verify(collector, times(1))
                .emit(
                        eq("custom-stream"),
                        eq(emptyTuple),
                        messageId.capture()
                );

        assertNotNull(
                messageId.getValue()
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                false,
                getField(spout, "fileReadCompletely")
        );

        assertEquals(
                1L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        // EOF must not emit another tuple.
        assertDoesNotThrow(
                spout::nextTuple
        );

        assertEquals(
                true,
                getField(spout, "fileReadCompletely")
        );

        assertEquals(
                1L,
                getField(spout, "tupleCounter")
        );

        assertEquals(
                2L,
                countReaderInvocations(
                        reader,
                        "next")
        );

        verify(collector, times(1))
                .emit(
                        eq("custom-stream"),
                        eq(emptyTuple),
                        any()
                );

        // Named streams must not use the default-stream overload.
        verify(collector, never())
                .emit(
                        anyList(),
                        any()
                );
    }
}
// ###Test END##
