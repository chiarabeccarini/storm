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
    public void test0024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0024");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setIgnoreSuffix("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout0.open(strMap8, topologyContext9, spoutOutputCollector10);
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
        org.junit.Assert.assertNotNull(topologyContext9);
        org.junit.Assert.assertNotNull(spoutOutputCollector10);
    }

    @Test
    public void test0128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0128");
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
    public void test0277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0277");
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
    public void test0499() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw0.test0499");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout10.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout21.setIgnoreSuffix("hi!");
        hdfsSpout18.fail((java.lang.Object) hdfsSpout21);
        hdfsSpout21.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout21.open(strMap30, topologyContext31, spoutOutputCollector32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout34.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout34.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout45.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout45.setIgnoreSuffix("hi!");
        hdfsSpout42.fail((java.lang.Object) hdfsSpout45);
        hdfsSpout45.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext55 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector56 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout45.open(strMap54, topologyContext55, spoutOutputCollector56);
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout0.open(strMap9, topologyContext31, spoutOutputCollector56);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! not found in classpath.");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(strMap30);
        org.junit.Assert.assertNotNull(topologyContext31);
        org.junit.Assert.assertNotNull(spoutOutputCollector32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(strMap54);
        org.junit.Assert.assertNotNull(topologyContext55);
        org.junit.Assert.assertNotNull(spoutOutputCollector56);
    }

    @Test
    public void test0601() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw1.test0601");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout4.getCollector();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer8 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout4.declareOutputFields(outputFieldsDeclarer8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
    }

    @Test
    public void test0873() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw1.test0873");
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

    @Test
    public void test0942() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw1.test0942");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setCommitFrequencyCount((int) 'a');
        hdfsSpout5.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout5.setReaderType("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer11 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout10.declareOutputFields(outputFieldsDeclarer11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1027");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout11.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout11.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout25.setIgnoreSuffix("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout25.open(strMap34, topologyContext35, spoutOutputCollector36);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: Can not create a Path from an empty string");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(strMap34);
        org.junit.Assert.assertNotNull(topologyContext35);
        org.junit.Assert.assertNotNull(spoutOutputCollector36);
    }
}
