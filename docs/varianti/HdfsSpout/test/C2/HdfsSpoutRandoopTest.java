package org.apache.storm.hdfs.spout.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

/**
 * Test generati da Randoop 4.3.4 e scelti tra tutti quelli prodotti. Ogni metodo è copiato senza modifiche
 * e conserva il nome che ha nell'output completo, in docs/randoop-raw.
 */
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class HdfsSpoutRandoopTest {

    public static boolean debug = false;

    @Test
    public void test0001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0001");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        java.lang.String[] strArray9 = new java.lang.String[] { "", "", "", "hi!" };
        // The following exception was thrown during execution in test generation
        try {
            org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputFields(strArray9);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: duplicate field ''");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(strArray9);
        org.junit.Assert.assertArrayEquals(strArray9, new java.lang.String[] { "", "", "", "hi!" });
    }

    @Test
    public void test0030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0030");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer1 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout0.declareOutputFields(outputFieldsDeclarer1);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
    }

    @Test
    public void test0080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0080");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) '4');
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer13 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout10.declareOutputFields(outputFieldsDeclarer13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test0104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0104");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout20.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.setIgnoreSuffix("hi!");
        hdfsSpout17.fail((java.lang.Object) hdfsSpout20);
        hdfsSpout20.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout20.open(strMap29, topologyContext30, spoutOutputCollector31);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout0.open(strMap8, topologyContext30, spoutOutputCollector33);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! not found in classpath.");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(topologyContext30);
        org.junit.Assert.assertNotNull(spoutOutputCollector31);
        org.junit.Assert.assertNotNull(spoutOutputCollector33);
    }

    @Test
    public void test0137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0137");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setIgnoreSuffix("hi!");
        hdfsSpout8.fail((java.lang.Object) hdfsSpout11);
        hdfsSpout11.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout11.open(strMap20, topologyContext21, spoutOutputCollector22);
        org.apache.hadoop.fs.Path path24 = hdfsSpout11.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(topologyContext21);
        org.junit.Assert.assertNotNull(spoutOutputCollector22);
        org.junit.Assert.assertNotNull(path24);
    }

    @Test
    public void test0316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0316");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setIgnoreSuffix("hi!");
        hdfsSpout8.fail((java.lang.Object) hdfsSpout11);
        hdfsSpout11.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout11.open(strMap20, topologyContext21, spoutOutputCollector22);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap35 = hdfsSpout34.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout34.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout38.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout47.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout47.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout53.setClocksInSync(true);
        java.lang.String[] strArray58 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout53.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout44.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout34.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout11.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout63.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout71.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout73.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout75.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout75.setSourceDir("hi!");
        hdfsSpout62.fail((java.lang.Object) "hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(topologyContext21);
        org.junit.Assert.assertNotNull(spoutOutputCollector22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNull(strMap35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(strArray58);
        org.junit.Assert.assertArrayEquals(strArray58, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout79);
    }

    @Test
    public void test0996() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw1.test0996");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout8.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout14.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout14.setLockTimeoutSec((int) '4');
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout30.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.setIgnoreSuffix("hi!");
        hdfsSpout27.fail((java.lang.Object) hdfsSpout30);
        hdfsSpout30.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext40 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout30.open(strMap39, topologyContext40, spoutOutputCollector41);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout43.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout54.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout54.setIgnoreSuffix("hi!");
        hdfsSpout51.fail((java.lang.Object) hdfsSpout54);
        hdfsSpout54.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext64 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector65 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout54.open(strMap63, topologyContext64, spoutOutputCollector65);
        hdfsSpout14.open(strMap18, topologyContext40, spoutOutputCollector65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout68.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout68.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout72.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout74.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout76.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout79.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout79.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout79.setIgnoreSuffix("hi!");
        hdfsSpout76.fail((java.lang.Object) hdfsSpout79);
        hdfsSpout79.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap88 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext89 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector90 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout79.open(strMap88, topologyContext89, spoutOutputCollector90);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector92 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout5.open(strMap18, topologyContext89, spoutOutputCollector92);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: Can not create a Path from an empty string");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(spoutOutputCollector15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(strMap39);
        org.junit.Assert.assertNotNull(topologyContext40);
        org.junit.Assert.assertNotNull(spoutOutputCollector41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(strMap63);
        org.junit.Assert.assertNotNull(topologyContext64);
        org.junit.Assert.assertNotNull(spoutOutputCollector65);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(strMap88);
        org.junit.Assert.assertNotNull(topologyContext89);
        org.junit.Assert.assertNotNull(spoutOutputCollector90);
        org.junit.Assert.assertNotNull(spoutOutputCollector92);
    }

    @Test
    public void test1005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1005");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setIgnoreSuffix("hi!");
        hdfsSpout8.fail((java.lang.Object) hdfsSpout11);
        hdfsSpout11.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout11.open(strMap20, topologyContext21, spoutOutputCollector22);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap35 = hdfsSpout34.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout34.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout38.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout47.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout47.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout53.setClocksInSync(true);
        java.lang.String[] strArray58 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout53.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout44.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout34.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout11.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout62.setCommitFrequencyCount((int) 'a');
        hdfsSpout64.close();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(topologyContext21);
        org.junit.Assert.assertNotNull(spoutOutputCollector22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNull(strMap35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(strArray58);
        org.junit.Assert.assertArrayEquals(strArray58, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
    }
}
