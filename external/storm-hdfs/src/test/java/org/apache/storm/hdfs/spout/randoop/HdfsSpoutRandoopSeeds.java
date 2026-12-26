package org.apache.storm.hdfs.spout.randoop;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import org.apache.storm.hdfs.spout.HdfsSpout;
import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;

/**
 * Oggetti che Randoop non sa costruire da solo: senza, i parametri di open sarebbero sempre null.
 */
public final class HdfsSpoutRandoopSeeds {

    private static final String WORK_DIR = "target/randoop/";

    private HdfsSpoutRandoopSeeds() {
    }

    public static Map<String, Object> emptyConf() {
        return new HashMap<>();
    }

    public static TopologyContext context() {
        TopologyContext context = mock(TopologyContext.class);
        when(context.getThisTaskId()).thenReturn(1);
        when(context.getThisComponentId()).thenReturn("hdfs-spout");
        return context;
    }

    public static SpoutOutputCollector collector() {
        return mock(SpoutOutputCollector.class);
    }

    // Percorsi relativi: gli stessi risultati in qualunque cartella si eseguano i test.
    public static HdfsSpout configuredSpout() {
        return new HdfsSpout()
                .setHdfsUri("file:///")
                .setReaderType("text")
                .setSourceDir(WORK_DIR + "in")
                .setArchiveDir(WORK_DIR + "done")
                .setBadFilesDir(WORK_DIR + "bad")
                .withOutputFields("riga");
    }
}
