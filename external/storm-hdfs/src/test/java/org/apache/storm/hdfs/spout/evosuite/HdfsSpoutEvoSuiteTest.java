package org.apache.storm.hdfs.spout.evosuite;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.StandardProtocolFamily;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.topology.OutputFieldsGetter;
import org.junit.jupiter.api.Test;

// Test generati da EvoSuite 1.2.0 su Storm 2.5.0, scelti e riscritti in JUnit 5. Il numero nel nome è quello del
// test originale, in docs/evosuite-raw.
class HdfsSpoutEvoSuiteTest {

    private final HdfsSpout spout = new HdfsSpout();

    @Test
    void evo00OutputFieldsAreDeclared() {
        HdfsSpout returned = spout.withOutputFields("hdfsspout.badfiles.dir", " reader", "KXXM85!*H",
                "ack cont not expliitly set on topology.", "u", "!lO(Xdh", null);

        spout.declareOutputFields(new OutputFieldsGetter());

        assertSame(spout, returned);
    }

    @Test
    void evo03DuplicateOutputFieldIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> spout.withOutputFields("fs.defaultFS", "fs.defaultFS"));
    }

    @Test
    void evo10StreamDeclaredWithoutOutputFields() {
        spout.withOutputStream("file:///");
        OutputFieldsGetter declarer = new OutputFieldsGetter();

        assertThrows(NullPointerException.class, () -> spout.declareOutputFields(declarer));
    }

    @Test
    void evo11FailOfUnknownMessageBeforeOpen() {
        assertDoesNotThrow(() -> spout.fail(StandardProtocolFamily.INET));
    }

    @Test
    void evo32NoLockDirBeforeOpen() {
        assertNull(spout.getLockDirPath());
    }

    @Test
    void evo21SetCommitFrequencySecReturnsSameSpout() {
        assertSame(spout, spout.setCommitFrequencySec(2009));
    }

    @Test
    void evo22SetLockDirReturnsSameSpout() {
        assertSame(spout, spout.setLockDir("..(*H%JDj?)G{"));
    }

    @Test
    void evo23SetLockTimeoutSecReturnsSameSpout() {
        assertSame(spout, spout.setLockTimeoutSec(-1511));
    }

    @Test
    void evo24SetMaxOutstandingReturnsSameSpout() {
        assertSame(spout, spout.setMaxOutstanding(3));
    }

    @Test
    void evo25SetSourceDirReturnsSameSpout() {
        assertSame(spout, spout.setSourceDir("@uz`y?|g($4j~[ul`"));
    }

    @Test
    void evo26WithConfigKeyReturnsSameSpout() {
        assertSame(spout, spout.withConfigKey("@uz`y?|g($4j~[ul`"));
    }

    @Test
    void evo27SetCommitFrequencyCountReturnsSameSpout() {
        assertSame(spout, spout.setCommitFrequencyCount(-706));
    }

    @Test
    void evo28SetArchiveDirReturnsSameSpout() {
        assertSame(spout, spout.setArchiveDir("_#_i4KN="));
    }

    @Test
    void evo30SetIgnoreSuffixReturnsSameSpout() {
        assertSame(spout, spout.setIgnoreSuffix("@uz`y?|g($4j~[ul`"));
    }

    @Test
    void evo31SetReaderTypeReturnsSameSpout() {
        assertSame(spout, spout.setReaderType("%Ocu>YT#r5R7l)"));
    }

    @Test
    void evo33SetBadFilesDirReturnsSameSpout() {
        assertSame(spout, spout.setBadFilesDir("%Ocu>YT#r5R7l)"));
    }

    @Test
    void evo34SetClocksInSyncReturnsSameSpout() {
        assertSame(spout, spout.setClocksInSync(false));
    }
}
