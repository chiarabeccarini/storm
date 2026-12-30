/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.storm.hdfs.spout;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.net.URI;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.storm.Config;
import org.apache.storm.hdfs.common.HdfsUtils;
import org.apache.storm.hdfs.security.HdfsSecurityUtil;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.base.BaseRichSpout;
import org.apache.storm.tuple.Fields;
import org.apache.storm.utils.ConfigUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HdfsSpout extends BaseRichSpout {

    // Other members
    private static final Logger LOG = LoggerFactory.getLogger(HdfsSpout.class);

    private static final String HDFS_URI_KEY = "hdfsspout.hdfs";
    private static final String READER_TYPE_KEY = "hdfsspout.reader.type";
    private static final String SOURCE_DIR_KEY = "hdfsspout.source.dir";
    private static final String ARCHIVE_DIR_KEY = "hdfsspout.archive.dir";
    private static final String BAD_DIR_KEY = "hdfsspout.badfiles.dir";
    private static final String LOCK_DIR_KEY = "hdfsspout.lock.dir";
    private static final String COMMIT_FREQ_COUNT_KEY = "hdfsspout.commit.count";
    private static final String COMMIT_FREQ_SEC_KEY = "hdfsspout.commit.sec";
    private static final String MAX_OUTSTANDING_KEY = "hdfsspout.max.outstanding";
    private static final String LOCK_TIMEOUT_KEY = "hdfsspout.lock.timeout.sec";
    private static final String CLOCKS_INSYNC_KEY = "hdfsspout.clocks.insync";
    private static final String IGNORE_SUFFIX_KEY = "hdfsspout.ignore.suffix";

    private final AtomicBoolean commitTimeElapsed = new AtomicBoolean(false);

    transient HashMap<MessageId, List<Object>> inflight = new HashMap<>();

    transient LinkedBlockingQueue<HdfsUtils.Pair<MessageId, List<Object>>> retryList =
        new LinkedBlockingQueue<>();

    transient HdfsUtils.Pair<Path, FileLock.LogEntry> lastExpiredLock = null;

    // User configurable
    private String hdfsUri;
    private String readerType;
    private Fields outputFields;
    private String sourceDir;
    private Path sourceDirPath;
    private String archiveDir;
    private Path archiveDirPath;
    private String badFilesDir;
    private Path badFilesDirPath;
    private String lockDir;
    private Path lockDirPath;

    private int commitFrequencyCount = Configs.DEFAULT_COMMIT_FREQ_COUNT;
    private int commitFrequencySec = Configs.DEFAULT_COMMIT_FREQ_SEC;
    private int maxOutstanding = Configs.DEFAULT_MAX_OUTSTANDING;
    private int lockTimeoutSec = Configs.DEFAULT_LOCK_TIMEOUT;

    private boolean clocksInSync = true;

    private final String inprogressSuffix = ".inprogress";

    private String ignoreSuffix = ".ignore";
    private String outputStreamName = null;

    private transient ProgressTracker tracker = null;
    private transient FileSystem hdfs;
    private transient FileReader reader;
    private transient SpoutOutputCollector collector;
    private transient Map<String, Object> conf = null;
    private transient FileLock lock;

    private String spoutId = null;

    private long lastExpiredLockTime = 0;
    private long tupleCounter = 0;

    private boolean ackEnabled = false;

    private int acksSinceLastCommit = 0;

    private transient Timer commitTimer;

    private boolean fileReadCompletely = true;

    private String configKey = Configs.DEFAULT_HDFS_CONFIG_KEY;

    public HdfsSpout() {
        // No explicit initialization is required because the fields
        // are initialized by their declarations or Java defaults.
    }

    private static String getFileProgress(FileReader reader) {
        return reader.getFilePath() + " " + reader.getFileOffset();
    }

    private static void releaseLockAndLog(FileLock fileLock, String spoutId) {
        try {
            if (fileLock != null) {
                fileLock.release();
                LOG.debug(
                    "Spout {} released FileLock. SpoutId = {}",
                    fileLock.getLockFile(),
                    spoutId
                );
            }
        } catch (IOException e) {
            LOG.error(
                "Unable to delete lock file : {} SpoutId ={}",
                fileLock.getLockFile(),
                spoutId,
                e
            );
        }
    }

    private static void validateOrMakeDir(
        FileSystem fs,
        Path dir,
        String dirDescription
    ) {
        try {
            if (fs.exists(dir)) {
                if (!fs.isDirectory(dir)) {
                    LOG.error(
                        "{} directory is a file, not a dir. {}",
                        dirDescription,
                        dir
                    );

                    throw new IllegalStateException(
                        dirDescription + " directory is a file, not a dir. " + dir
                    );
                }
            } else if (!fs.mkdirs(dir)) {
                LOG.error(
                    "Unable to create {} directory {}",
                    dirDescription,
                    dir
                );

                throw new IllegalStateException(
                    "Unable to create " + dirDescription + " directory " + dir
                );
            }
        } catch (IOException e) {
            LOG.error(
                "Unable to create {} directory {}",
                dirDescription,
                dir,
                e
            );

            throw new IllegalStateException(
                "Unable to create " + dirDescription + " directory " + dir,
                e
            );
        }
    }

    static void checkValidReader(String readerType) {
        if (readerType.equalsIgnoreCase(Configs.TEXT)
            || readerType.equalsIgnoreCase(Configs.SEQ)) {
            return;
        }

        try {
            Class<?> classType = Class.forName(readerType);

            classType.getConstructor(
                FileSystem.class,
                Path.class,
                Map.class
            );

            if (!FileReader.class.isAssignableFrom(classType)) {
                LOG.error("{} not a FileReader", readerType);

                throw new IllegalArgumentException(
                    readerType + " not a FileReader."
                );
            }

        } catch (ClassNotFoundException e) {
            LOG.error("{} not found in classpath.", readerType, e);

            throw new IllegalArgumentException(
                readerType + " not found in classpath.",
                e
            );

        } catch (NoSuchMethodException e) {
            LOG.error(
                "{} is missing the expected constructor for Readers.",
                readerType,
                e
            );

            throw new IllegalArgumentException(
                readerType + " is missing the expected constuctor for Readers."
            );
        }
    }

    public HdfsSpout setHdfsUri(String hdfsUri) {
        this.hdfsUri = hdfsUri;
        return this;
    }

    public HdfsSpout setReaderType(String readerType) {
        this.readerType = readerType;
        return this;
    }

    public HdfsSpout setSourceDir(String sourceDir) {
        this.sourceDir = sourceDir;
        return this;
    }

    public HdfsSpout setArchiveDir(String archiveDir) {
        this.archiveDir = archiveDir;
        return this;
    }

    public HdfsSpout setBadFilesDir(String badFilesDir) {
        this.badFilesDir = badFilesDir;
        return this;
    }

    public HdfsSpout setLockDir(String lockDir) {
        this.lockDir = lockDir;
        return this;
    }

    public HdfsSpout setCommitFrequencyCount(int commitFrequencyCount) {
        this.commitFrequencyCount = commitFrequencyCount;
        return this;
    }

    public HdfsSpout setCommitFrequencySec(int commitFrequencySec) {
        this.commitFrequencySec = commitFrequencySec;
        return this;
    }

    public HdfsSpout setMaxOutstanding(int maxOutstanding) {
        this.maxOutstanding = maxOutstanding;
        return this;
    }

    public HdfsSpout setLockTimeoutSec(int lockTimeoutSec) {
        this.lockTimeoutSec = lockTimeoutSec;
        return this;
    }

    public HdfsSpout setClocksInSync(boolean clocksInSync) {
        this.clocksInSync = clocksInSync;
        return this;
    }

    public HdfsSpout setIgnoreSuffix(String ignoreSuffix) {
        this.ignoreSuffix = ignoreSuffix;
        return this;
    }

    /**
     * Output field names. Number of fields depends upon the reader type.
     */
    public HdfsSpout withOutputFields(String... fields) {
        outputFields = new Fields(fields);
        return this;
    }

    /**
     * Set key name under which HDFS options are placed.
     * Similar to HDFS bolt. Default key name is 'hdfs.config'.
     */
    public HdfsSpout withConfigKey(String configKey) {
        this.configKey = configKey;
        return this;
    }

    /**
     * Set output stream name.
     */
    public HdfsSpout withOutputStream(String streamName) {
        this.outputStreamName = streamName;
        return this;
    }

    public Path getLockDirPath() {
        return lockDirPath;
    }

    public SpoutOutputCollector getCollector() {
        return collector;
    }

    @Override
    public void nextTuple() {
        LOG.trace("Next Tuple {}", spoutId);

        // 1) First re-emit any previously failed tuples.
        if (!retryList.isEmpty()) {
            LOG.debug("Sending tuple from retry list");

            HdfsUtils.Pair<MessageId, List<Object>> pair = retryList.remove();

            emitData(pair.getValue(), pair.getKey());
            return;
        }

        if (ackEnabled && tracker.size() >= maxOutstanding) {
            LOG.warn(
                "Waiting for more ACKs before generating new tuples. "
                    + "Progress tracker size has reached limit {}, SpoutID {}",
                maxOutstanding,
                spoutId
            );

            // Allow the configured spout wait strategy to run.
            return;
        }

        // 2) Process tuples from HDFS.
        while (true) {
            try {
                if (!processNextTuple()) {
                    return;
                }
            } catch (IOException e) {
                LOG.error(
                    "I/O Error processing at file location {}",
                    getFileProgress(reader),
                    e
                );

                // Allow the configured spout wait strategy to run.
                return;

            } catch (ParseException e) {
                LOG.error(
                    "Parsing error when processing at file location {}. "
                        + "Skipping remainder of file.",
                    getFileProgress(reader),
                    e
                );

                markFileAsBad(reader.getFilePath());

                // Continue processing the next file rather than
                // triggering the spout wait strategy.
            }
        }
    }

    private boolean processNextTuple() throws IOException, ParseException {
        // 3) Select a new file if one is not already open.
        boolean newReader = false;

        if (reader == null) {
            reader = pickNextFile();

            if (reader == null) {
                LOG.debug(
                    "Currently no new files to process under : {}",
                    sourceDirPath
                );
                return false;
            }

            fileReadCompletely = false;
            newReader = true;
        }

        if (fileReadCompletely) {
            // Wait for more ACKs before proceeding.
            return false;
        }

        // 4) Read the record and update progress.
        List<Object> tuple = reader.next();

        if (tuple != null) {
            processReadTuple(tuple);
            return false;
        }

        fileReadCompletely = true;

        // An empty newly opened reader can be completed immediately.
        if (!ackEnabled || newReader) {
            markFileAsDone(reader.getFilePath());
        }

        return true;
    }

    private void processReadTuple(List<Object> tuple) {
        fileReadCompletely = false;

        ++tupleCounter;

        MessageId msgId = new MessageId(
            tupleCounter,
            reader.getFilePath(),
            reader.getFileOffset()
        );

        emitData(tuple, msgId);

        if (!ackEnabled) {
            ++acksSinceLastCommit;

            // Assume immediate ACK in non-ACK mode.
            commitProgress(reader.getFileOffset());
        } else {
            commitProgress(tracker.getCommitPosition());
        }
    }

    // Commit progress into the lock file when the threshold is reached.
    private void commitProgress(FileOffset position) {
        if (position == null) {
            return;
        }

        if (lock != null && canCommitNow()) {
            try {
                String pos = position.toString();

                lock.heartbeat(pos);

                LOG.debug("{} Committed progress. {}", spoutId, pos);

                acksSinceLastCommit = 0;
                commitTimeElapsed.set(false);

                setupCommitElapseTimer();

            } catch (IOException e) {
                LOG.error(
                    "Unable to commit progress Will retry later. Spout ID = {}",
                    spoutId,
                    e
                );
            }
        }
    }

    private void setupCommitElapseTimer() {
        if (commitFrequencySec <= 0) {
            return;
        }

        TimerTask timerTask = new TimerTask() {
            @Override
            public void run() {
                commitTimeElapsed.set(true);
            }
        };

        commitTimer.schedule(timerTask, commitFrequencySec * 1000);
    }

    private void markFileAsDone(Path filePath) {
        try {
            Path newFile = renameCompletedFile(reader.getFilePath());

            LOG.info(
                "Completed processing {}. Spout Id = {}",
                newFile,
                spoutId
            );

        } catch (IOException e) {
            LOG.error(
                "Unable to archive completed file{} Spout ID {}",
                filePath,
                spoutId,
                e
            );
        }

        closeReaderAndResetTrackers();
    }

    private void markFileAsBad(Path file) {
        String fileName = file.toString();

        String fileNameMinusSuffix =
            fileName.substring(0, fileName.indexOf(inprogressSuffix));

        String originalName = new Path(fileNameMinusSuffix).getName();

        Path newFile = new Path(
            badFilesDirPath + Path.SEPARATOR + originalName
        );

        LOG.info(
            "Moving bad file {} to {}. Processed it till offset {}. SpoutID= {}",
            originalName,
            newFile,
            tracker.getCommitPosition(),
            spoutId
        );

        try {
            if (!hdfs.rename(file, newFile)) {
                throw new IOException(
                    "Move failed for bad file: " + file
                );
            }
        } catch (IOException e) {
            LOG.warn(
                "Error moving bad file: {} to destination {} SpoutId ={}",
                file,
                newFile,
                spoutId,
                e
            );
        }

        closeReaderAndResetTrackers();
    }

    private void closeReaderAndResetTrackers() {
        inflight.clear();
        tracker.offsets.clear();
        retryList.clear();

        reader.close();
        reader = null;

        releaseLockAndLog(lock, spoutId);
        lock = null;
    }

    protected void emitData(List<Object> tuple, MessageId id) {
        LOG.trace("Emitting - {}", id);

        if (outputStreamName == null) {
            collector.emit(tuple, id);
        } else {
            collector.emit(outputStreamName, tuple, id);
        }

        inflight.put(id, tuple);
    }

    @Override
    public void open(
        Map<String, Object> conf,
        TopologyContext context,
        SpoutOutputCollector collector
    ) {
        LOG.info("Opening HDFS Spout");

        this.conf = conf;

        this.commitTimer = new Timer(
            context.getThisTaskId() + "-commit-timer",
            true
        );

        this.tracker = new ProgressTracker();
        this.collector = collector;

        Configuration hdfsConfig = new Configuration();

        initializeHdfs(conf, hdfsConfig);
        configureReader(conf);
        configureDirectories(conf);
        configureLockSettings(conf);
        configureAckSettings(conf);
        configureCommitSettings(conf);
        configureOtherSettings(conf);

        spoutId = context.getThisComponentId();

        setupCommitElapseTimer();
    }

    private void initializeHdfs(
        Map<String, Object> conf,
        Configuration hdfsConfig
    ) {
        if (this.hdfsUri == null && conf.containsKey(HDFS_URI_KEY)) {
            this.hdfsUri = conf.get(HDFS_URI_KEY).toString();
        }

        if (this.hdfsUri == null) {
            throw new IllegalStateException("HDFS Uri not set on spout");
        }

        try {
            this.hdfs = FileSystem.get(
                URI.create(hdfsUri),
                hdfsConfig
            );
        } catch (IOException e) {
            LOG.error("Unable to instantiate file system", e);

            throw new IllegalStateException(
                "Unable to instantiate file system",
                e
            );
        }

        configureHdfsOverrides(conf, hdfsConfig);
    }

    @SuppressWarnings("unchecked")
    private void configureHdfsOverrides(
        Map<String, Object> conf,
        Configuration hdfsConfig
    ) {
        if (!conf.containsKey(configKey)) {
            return;
        }

        Map<String, Object> map =
            (Map<String, Object>) conf.get(configKey);

        if (map == null) {
            return;
        }

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String keyName = entry.getKey();
            String value = String.valueOf(entry.getValue());

            LOG.info(
                "HDFS Config override : {} = {} ",
                keyName,
                ConfigUtils.isCredentialKey(keyName)
                    ? "*****"
                    : value
            );

            hdfsConfig.set(keyName, value);
        }

        try {
            HdfsSecurityUtil.login(conf, hdfsConfig);
        } catch (IOException e) {
            LOG.error("HDFS Login failed ", e);

            throw new IllegalStateException(e);
        }
    }

    private void configureReader(Map<String, Object> conf) {
        if (readerType == null && conf.containsKey(READER_TYPE_KEY)) {
            readerType = conf.get(READER_TYPE_KEY).toString();
        }

        checkValidReader(readerType);
    }

    private void configureDirectories(Map<String, Object> conf) {
        configureSourceDirectory(conf);
        configureArchiveDirectory(conf);
        configureBadFilesDirectory(conf);
    }

    private void configureSourceDirectory(Map<String, Object> conf) {
        if (sourceDir == null && conf.containsKey(SOURCE_DIR_KEY)) {
            sourceDir = conf.get(SOURCE_DIR_KEY).toString();
        }

        if (sourceDir == null) {
            LOG.error("{} setting is required", SOURCE_DIR_KEY);

            throw new IllegalArgumentException(
                SOURCE_DIR_KEY + " setting is required"
            );
        }

        this.sourceDirPath = new Path(sourceDir);
    }

    private void configureArchiveDirectory(Map<String, Object> conf) {
        if (archiveDir == null && conf.containsKey(ARCHIVE_DIR_KEY)) {
            archiveDir = conf.get(ARCHIVE_DIR_KEY).toString();
        }

        if (archiveDir == null) {
            LOG.error("{} setting is required", ARCHIVE_DIR_KEY);

            throw new IllegalArgumentException(
                ARCHIVE_DIR_KEY + " setting is required"
            );
        }

        this.archiveDirPath = new Path(archiveDir);

        validateOrMakeDir(hdfs, archiveDirPath, "Archive");
    }

    private void configureBadFilesDirectory(Map<String, Object> conf) {
        if (badFilesDir == null && conf.containsKey(BAD_DIR_KEY)) {
            badFilesDir = conf.get(BAD_DIR_KEY).toString();
        }

        if (badFilesDir == null) {
            LOG.error("{} setting is required", BAD_DIR_KEY);

            throw new IllegalArgumentException(
                BAD_DIR_KEY + " setting is required"
            );
        }

        this.badFilesDirPath = new Path(badFilesDir);

        validateOrMakeDir(hdfs, badFilesDirPath, "bad files");
    }

    private void configureLockSettings(Map<String, Object> conf) {
        if (conf.containsKey(IGNORE_SUFFIX_KEY)) {
            this.ignoreSuffix = conf.get(IGNORE_SUFFIX_KEY).toString();
        }

        if (lockDir == null && conf.containsKey(LOCK_DIR_KEY)) {
            lockDir = conf.get(LOCK_DIR_KEY).toString();
        }

        if (lockDir == null) {
            lockDir = getDefaultLockDir(sourceDirPath);
        }

        this.lockDirPath = new Path(lockDir);

        validateOrMakeDir(hdfs, lockDirPath, "locks");

        if (conf.get(LOCK_TIMEOUT_KEY) != null) {
            this.lockTimeoutSec = Integer.parseInt(
                conf.get(LOCK_TIMEOUT_KEY).toString()
            );
        }
    }

    private void configureAckSettings(Map<String, Object> conf) {
        Object ackers = conf.get(Config.TOPOLOGY_ACKER_EXECUTORS);

        if (ackers != null) {
            int ackerCount = Integer.parseInt(ackers.toString());

            this.ackEnabled = (ackerCount > 0);

            LOG.debug("ACKer count = {}", ackerCount);
        } else {
            this.ackEnabled = true;

            LOG.debug("ACK count not explicitly set on topology.");
        }

        LOG.info(
            "ACK mode is {}",
            ackEnabled ? "enabled" : "disabled"
        );
    }

    private void configureCommitSettings(Map<String, Object> conf) {
        if (conf.get(COMMIT_FREQ_COUNT_KEY) != null) {
            commitFrequencyCount = Integer.parseInt(
                conf.get(COMMIT_FREQ_COUNT_KEY).toString()
            );
        }

        if (conf.get(COMMIT_FREQ_SEC_KEY) != null) {
            commitFrequencySec = Integer.parseInt(
                conf.get(COMMIT_FREQ_SEC_KEY).toString()
            );

            if (commitFrequencySec <= 0) {
                throw new IllegalArgumentException(
                    COMMIT_FREQ_SEC_KEY
                        + " setting must be greater than 0"
                );
            }
        }

        if (conf.get(MAX_OUTSTANDING_KEY) != null) {
            maxOutstanding = Integer.parseInt(
                conf.get(MAX_OUTSTANDING_KEY).toString()
            );
        }
    }

    private void configureOtherSettings(Map<String, Object> conf) {
        if (conf.get(CLOCKS_INSYNC_KEY) != null) {
            clocksInSync = Boolean.parseBoolean(
                conf.get(CLOCKS_INSYNC_KEY).toString()
            );
        }
    }

    @Override
    public void close() {
        this.commitTimer.cancel();
    }

    private String getDefaultLockDir(Path sourceDirPath) {
        return sourceDirPath.toString()
            + Path.SEPARATOR
            + Configs.DEFAULT_LOCK_DIR;
    }

    @Override
    public void ack(Object msgId) {
        LOG.trace(
            "Ack received for msg {} on spout {}",
            msgId,
            spoutId
        );

        if (!ackEnabled) {
            return;
        }

        MessageId id = (MessageId) msgId;

        inflight.remove(id);

        ++acksSinceLastCommit;

        tracker.recordAckedOffset(id.offset);

        commitProgress(tracker.getCommitPosition());

        if (fileReadCompletely && inflight.isEmpty()) {
            markFileAsDone(reader.getFilePath());
            reader = null;
        }

        super.ack(msgId);
    }

    private boolean canCommitNow() {
        if (commitFrequencyCount > 0
            && acksSinceLastCommit >= commitFrequencyCount) {
            return true;
        }

        return commitTimeElapsed.get();
    }

    @Override
    public void fail(Object msgId) {
        LOG.trace(
            "Fail received for msg id {} on spout {}",
            msgId,
            spoutId
        );

        super.fail(msgId);

        if (ackEnabled) {
            HdfsUtils.Pair<MessageId, List<Object>> item =
                HdfsUtils.Pair.of(
                    msgId,
                    inflight.remove(msgId)
                );

            retryList.add(item);
        }
    }

    private FileReader pickNextFile() {
        try {
            // 1) Prefer abandoned files.
            lock = getOldestExpiredLock();

            if (lock != null) {
                LOG.debug(
                    "Spout {} now took over ownership of abandoned FileLock {}",
                    spoutId,
                    lock.getLockFile()
                );

                Path file = getFileForLockFile(
                    lock.getLockFile(),
                    sourceDirPath
                );

                String resumeFromOffset =
                    lock.getLastLogEntry().fileOffset;

                LOG.info(
                    "Resuming processing of abandoned file : {}",
                    file
                );

                return createFileReader(file, resumeFromOffset);
            }

            // 2) Otherwise select the oldest eligible source file.
            Collection<Path> listing =
                HdfsUtils.listFilesByModificationTime(
                    hdfs,
                    sourceDirPath,
                    0
                );

            for (Path file : listing) {
                FileReader result = tryOpenSourceFile(file);

                if (result != null) {
                    return result;
                }
            }

            return null;

        } catch (IOException e) {
            LOG.error(
                "Unable to select next file for consumption {}",
                sourceDirPath,
                e
            );

            return null;
        }
    }

    private FileReader tryOpenSourceFile(Path file) throws IOException {
        if (file.getName().endsWith(inprogressSuffix)
            || file.getName().endsWith(ignoreSuffix)) {
            return null;
        }

        lock = FileLock.tryLock(
            hdfs,
            file,
            lockDirPath,
            spoutId
        );

        if (lock == null) {
            LOG.debug(
                "Unable to get FileLock for {}, so skipping it.",
                file
            );

            return null;
        }

        return createReaderForLockedFile(file);
    }

    private FileReader createReaderForLockedFile(Path file) {
        try {
            Path newFile = renameToInProgressFile(file);

            FileReader result = createFileReader(newFile);

            LOG.info("Processing : {} ", file);

            return result;

        } catch (Exception e) {
            LOG.error("Skipping file {}", file, e);

            releaseLockAndLog(lock, spoutId);

            return null;
        }
    }

    /**
     * If clocks are in sync, acquires the oldest expired lock.
     * Otherwise, on the first call, remembers the oldest expired lock.
     * On the next call, checks whether that lock has been updated.
     * If it has not been updated, acquires the lock.
     *
     * @return a lock object
     */
    private FileLock getOldestExpiredLock() throws IOException {
        // 1 - Acquire lock on directory.
        DirLock dirlock = DirLock.tryLock(hdfs, lockDirPath);

        if (dirlock == null) {
            dirlock = DirLock.takeOwnershipIfStale(
                hdfs,
                lockDirPath,
                lockTimeoutSec
            );

            if (dirlock == null) {
                LOG.debug(
                    "Spout {} could not take over ownership of DirLock for {}",
                    spoutId,
                    lockDirPath
                );

                return null;
            }

            LOG.debug(
                "Spout {} now took over ownership of abandoned DirLock for {}",
                spoutId,
                lockDirPath
            );
        } else {
            LOG.debug(
                "Spout {} now owns DirLock for {}",
                spoutId,
                lockDirPath
            );
        }

        try {
            return acquireExpiredFileLock();
        } finally {
            dirlock.release();

            LOG.debug(
                "Released DirLock {}, SpoutID {} ",
                dirlock.getLockFile(),
                spoutId
            );
        }
    }

    private FileLock acquireExpiredFileLock() throws IOException {
        // 2 - If clocks are in sync, acquire the oldest expired lock.
        if (clocksInSync) {
            return FileLock.acquireOldestExpiredLock(
                hdfs,
                lockDirPath,
                lockTimeoutSec,
                spoutId
            );
        }

        // 3 - If clocks are not in sync, remember the oldest lock first.
        if (lastExpiredLock == null) {
            lastExpiredLock = FileLock.locateOldestExpiredLock(
                hdfs,
                lockDirPath,
                lockTimeoutSec
            );

            lastExpiredLockTime = System.currentTimeMillis();

            return null;
        }

        // Check whether the configured timeout has elapsed.
        if (hasExpired(lastExpiredLockTime)) {
            return null;
        }

        FileLock.LogEntry lastEntry = FileLock.getLastEntry(
            hdfs,
            lastExpiredLock.getKey()
        );

        if (lastEntry.equals(lastExpiredLock.getValue())) {
            FileLock result = FileLock.takeOwnership(
                hdfs,
                lastExpiredLock.getKey(),
                lastEntry,
                spoutId
            );

            lastExpiredLock = null;

            return result;
        }

        // The lock file has changed, so leave it alone.
        lastExpiredLock = null;

        return null;
    }

    private boolean hasExpired(long lastModifyTime) {
        return (System.currentTimeMillis() - lastModifyTime)
            < lockTimeoutSec * 1000;
    }

    /**
     * Creates a reader that reads from the beginning of a file.
     *
     * @param file file to read
     */
    private FileReader createFileReader(Path file)
        throws IOException {

        if (readerType.equalsIgnoreCase(Configs.SEQ)) {
            return new SequenceFileReader(
                this.hdfs,
                file,
                conf
            );
        }

        if (readerType.equalsIgnoreCase(Configs.TEXT)) {
            return new TextFileReader(
                this.hdfs,
                file,
                conf
            );
        }

        try {
            Class<?> clsType = Class.forName(readerType);

            Constructor<?> constructor = clsType.getConstructor(
                FileSystem.class,
                Path.class,
                Map.class
            );

            return (FileReader) constructor.newInstance(
                this.hdfs,
                file,
                conf
            );

        } catch (Exception e) {
            LOG.error(e.getMessage(), e);

            throw new IllegalStateException(
                "Unable to instantiate " + readerType + " reader",
                e
            );
        }
    }

    /**
     * Creates a reader that starts reading from the specified offset.
     *
     * @param file the file to read
     * @param offset the offset string understood by the reader
     */
    private FileReader createFileReader(Path file, String offset)
        throws IOException {

        if (readerType.equalsIgnoreCase(Configs.SEQ)) {
            return new SequenceFileReader(
                this.hdfs,
                file,
                conf,
                offset
            );
        }

        if (readerType.equalsIgnoreCase(Configs.TEXT)) {
            return new TextFileReader(
                this.hdfs,
                file,
                conf,
                offset
            );
        }

        try {
            Class<?> clsType = Class.forName(readerType);

            Constructor<?> constructor = clsType.getConstructor(
                FileSystem.class,
                Path.class,
                Map.class,
                String.class
            );

            return (FileReader) constructor.newInstance(
                this.hdfs,
                file,
                conf,
                offset
            );

        } catch (Exception e) {
            LOG.error(e.getMessage(), e);

            throw new IllegalStateException(
                "Unable to instantiate " + readerType,
                e
            );
        }
    }

    /**
     * Renames files with the .inprogress suffix.
     *
     * @return path of the renamed file
     * @throws IOException if the operation fails
     */
    private Path renameToInProgressFile(Path file)
        throws IOException {

        Path newFile = new Path(
            file.toString() + inprogressSuffix
        );

        try {
            if (hdfs.rename(file, newFile)) {
                return newFile;
            }

            throw new RenameException(file, newFile);

        } catch (IOException e) {
            throw new RenameException(file, newFile, e);
        }
    }

    /**
     * Returns the corresponding input file in sourceDirPath
     * for the specified lock file.
     * If no such file is found, returns null.
     */
    private Path getFileForLockFile(
        Path lockFile,
        Path sourceDirPath
    ) throws IOException {

        String lockFileName = lockFile.getName();

        Path dataFile = new Path(
            sourceDirPath
                + Path.SEPARATOR
                + lockFileName
                + inprogressSuffix
        );

        if (hdfs.exists(dataFile)) {
            return dataFile;
        }

        dataFile = new Path(
            sourceDirPath
                + Path.SEPARATOR
                + lockFileName
        );

        if (hdfs.exists(dataFile)) {
            return dataFile;
        }

        return null;
    }

    // Rename completed files and return the new file path.
    private Path renameCompletedFile(Path file) throws IOException {
        String fileName = file.toString();

        String fileNameMinusSuffix =
            fileName.substring(
                0,
                fileName.indexOf(inprogressSuffix)
            );

        String newName = new Path(fileNameMinusSuffix).getName();

        Path newFile = new Path(
            archiveDirPath + Path.SEPARATOR + newName
        );

        LOG.info(
            "Completed consuming file {}",
            fileNameMinusSuffix
        );

        if (!hdfs.rename(file, newFile)) {
            throw new IOException(
                "Rename failed for file: " + file
            );
        }

        LOG.debug(
            "Renamed file {} to {} ",
            file,
            newFile
        );

        return newFile;
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        if (outputStreamName != null) {
            declarer.declareStream(
                outputStreamName,
                outputFields
            );
        } else {
            declarer.declare(outputFields);
        }
    }

    static class MessageId implements Comparable<MessageId> {

        public long msgNumber;
        public String fullPath;
        public FileOffset offset;

        MessageId(long msgNumber, Path fullPath, FileOffset offset) {
            this.msgNumber = msgNumber;
            this.fullPath = fullPath.toString();
            this.offset = offset;
        }

        @Override
        public String toString() {
            return "{'" + fullPath + "':" + offset + "}";
        }

        @Override
        public int compareTo(MessageId rhs) {
            if (msgNumber < rhs.msgNumber) {
                return -1;
            }

            if (msgNumber > rhs.msgNumber) {
                return 1;
            }

            return 0;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }

            if (!(obj instanceof MessageId)) {
                return false;
            }

            MessageId other = (MessageId) obj;

            return msgNumber == other.msgNumber;
        }

        @Override
        public int hashCode() {
            return Objects.hash(msgNumber);
        }
    }

    private static class RenameException extends IOException {

        public final Path oldFile;
        public final Path newFile;

        RenameException(Path oldFile, Path newFile) {
            super(
                "Rename of " + oldFile + " to " + newFile + " failed"
            );

            this.oldFile = oldFile;
            this.newFile = newFile;
        }

        RenameException(
            Path oldFile,
            Path newFile,
            IOException cause
        ) {
            super(
                "Rename of " + oldFile + " to " + newFile + " failed",
                cause
            );

            this.oldFile = oldFile;
            this.newFile = newFile;
        }
    }
}
