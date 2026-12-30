package org.apache.storm.hdfs.spout.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class HdfsSpoutRandoopRaw2 {

    public static boolean debug = false;

    public void assertBooleanArrayEquals(boolean[] expectedArray, boolean[] actualArray) {
        if (expectedArray.length != actualArray.length) {
            throw new AssertionError("Array lengths differ: " + expectedArray.length + " != " + actualArray.length);
        }
        for (int i = 0; i < expectedArray.length; i++) {
            if (expectedArray[i] != actualArray[i]) {
                throw new AssertionError("Arrays differ at index " + i + ": " + expectedArray[i] + " != " + actualArray[i]);
            }
        }
    }

    @Test
    public void test1001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1001");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setArchiveDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = hdfsSpout17.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(strMap20);
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1002");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.withOutputStream("");
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = hdfsSpout28.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNull(strMap29);
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1003");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        java.lang.Class<?> wildcardClass13 = hdfsSpout12.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1004");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setMaxOutstanding((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setLockDir("");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer12 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout9.declareOutputFields(outputFieldsDeclarer12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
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

    @Test
    public void test1006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1006");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout15.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.setCommitFrequencyCount((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setSourceDir("hi!");
        hdfsSpout21.fail((java.lang.Object) hdfsSpout36);
        hdfsSpout14.fail((java.lang.Object) hdfsSpout21);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout14.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout14.setClocksInSync(false);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector43 = hdfsSpout14.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNull(spoutOutputCollector43);
    }

    @Test
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1007");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1008");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = hdfsSpout17.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout17.setBadFilesDir("");
        java.lang.Object obj21 = new java.lang.Object();
        hdfsSpout17.fail(obj21);
        hdfsSpout14.fail((java.lang.Object) hdfsSpout17);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout17.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setMaxOutstanding(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1009");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        hdfsSpout6.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1010");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        hdfsSpout2.deactivate();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector4 = hdfsSpout2.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(spoutOutputCollector4);
    }

    @Test
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1011");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1012");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout15.setSourceDir("");
        org.apache.hadoop.fs.Path path24 = hdfsSpout15.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout15.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setCommitFrequencyCount((int) (short) 0);
        hdfsSpout10.fail((java.lang.Object) hdfsSpout26);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout26.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout26.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1013");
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
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1014");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setMaxOutstanding((int) ' ');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
    }

    @Test
    public void test1015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1015");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout16.setCommitFrequencyCount((int) (byte) 10);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = hdfsSpout24.getComponentConfiguration();
        hdfsSpout15.ack((java.lang.Object) hdfsSpout24);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setHdfsUri("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer33 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout30.declareOutputFields(outputFieldsDeclarer33);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNull(strMap25);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
    }

    @Test
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1016");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setCommitFrequencySec((int) (byte) 100);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector14 = hdfsSpout6.getCollector();
        org.apache.hadoop.fs.Path path15 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNull(spoutOutputCollector14);
        org.junit.Assert.assertNull(path15);
    }

    @Test
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1017");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout12.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout18.setMaxOutstanding(0);
        hdfsSpout9.fail((java.lang.Object) 0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
    }

    @Test
    public void test1018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1018");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(true);
        java.lang.String[] strArray24 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout19.withOutputFields(strArray24);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout7.withOutputFields(strArray24);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer27 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout26.declareOutputFields(outputFieldsDeclarer27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(path8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(strArray24);
        org.junit.Assert.assertArrayEquals(strArray24, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1019");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1020");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1021");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setSourceDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout12.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout12.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(spoutOutputCollector15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1022");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1023");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout7.setSourceDir("hi!");
        hdfsSpout7.activate();
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout20.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout26.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout33.setLockDir("hi!");
        org.apache.hadoop.fs.Path path38 = hdfsSpout33.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout33.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout41.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setClocksInSync(true);
        java.lang.String[] strArray52 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout33.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout26.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout7.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout0.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setIgnoreSuffix("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNull(path38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(strArray52);
        org.junit.Assert.assertArrayEquals(strArray52, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1024");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout10.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout10.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout10.setCommitFrequencySec((int) (short) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1025");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1026");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout12.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockDir("hi!");
        org.apache.hadoop.fs.Path path24 = hdfsSpout19.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout19.setIgnoreSuffix("hi!");
        hdfsSpout18.fail((java.lang.Object) hdfsSpout26);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout26.setArchiveDir("");
        hdfsSpout11.ack((java.lang.Object) hdfsSpout29);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout11.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout32);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1027");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1028");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setArchiveDir("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer13 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1029");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout8.setCommitFrequencyCount((-1));
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockDir("hi!");
        org.apache.hadoop.fs.Path path29 = hdfsSpout24.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout24.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setArchiveDir("hi!");
        hdfsSpout19.fail((java.lang.Object) hdfsSpout31);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout35.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout35.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout44.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout44.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout44.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout52.setCommitFrequencyCount(0);
        hdfsSpout43.fail((java.lang.Object) hdfsSpout54);
        hdfsSpout54.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout59.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout59.setLockDir("hi!");
        org.apache.hadoop.fs.Path path64 = hdfsSpout59.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout59.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path67 = hdfsSpout66.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout66.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout66.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout72.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout72.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout76.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setClocksInSync(true);
        java.lang.String[] strArray83 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout78.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout66.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout58.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout19.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout16.withOutputFields(strArray83);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNull(path29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNull(path64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNull(path67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(strArray83);
        org.junit.Assert.assertArrayEquals(strArray83, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout88);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1030");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = hdfsSpout15.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setLockDir("");
        hdfsSpout8.fail((java.lang.Object) hdfsSpout22);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout8.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout25);
    }

    @Test
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1031");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout18.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout18.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout18.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout29.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap40 = hdfsSpout39.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout39.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout43.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout52.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout52.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setClocksInSync(true);
        java.lang.String[] strArray63 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout58.withOutputFields(strArray63);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout49.withOutputFields(strArray63);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout39.withOutputFields(strArray63);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout18.withOutputFields(strArray63);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout17.withOutputFields(strArray63);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout12.withOutputFields(strArray63);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNull(strMap40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(strArray63);
        org.junit.Assert.assertArrayEquals(strArray63, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout69);
    }

    @Test
    public void test1032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1032");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path11 = hdfsSpout6.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setLockDir("hi!");
        org.apache.hadoop.fs.Path path19 = hdfsSpout14.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout14.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout14.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout14.setCommitFrequencySec((int) 'a');
        hdfsSpout13.ack((java.lang.Object) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout13.setMaxOutstanding(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNull(path19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
    }

    @Test
    public void test1033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1033");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        hdfsSpout19.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
    }

    @Test
    public void test1034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1034");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = hdfsSpout15.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.withOutputStream("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1035");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = hdfsSpout18.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout18.setMaxOutstanding((int) '4');
        org.apache.hadoop.fs.Path path26 = hdfsSpout25.getLockDirPath();
        hdfsSpout17.ack((java.lang.Object) hdfsSpout25);
        hdfsSpout17.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout29.activate();
        hdfsSpout29.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout29.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout29.setCommitFrequencyCount(1);
        java.util.Map<java.lang.String, java.lang.Object> strMap37 = hdfsSpout36.getComponentConfiguration();
        hdfsSpout17.ack((java.lang.Object) hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(strMap23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNull(path26);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNull(strMap37);
    }

    @Test
    public void test1036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1036");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.withConfigKey("");
        hdfsSpout20.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1037");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencyCount(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1038");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer12 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout11.declareOutputFields(outputFieldsDeclarer12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1039");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1040");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec((int) ' ');
        hdfsSpout15.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1041");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setSourceDir("hi!");
        hdfsSpout10.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1042");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout8.setLockDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1043");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.hadoop.fs.Path path12 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout7.setIgnoreSuffix("hi!");
        hdfsSpout6.fail((java.lang.Object) hdfsSpout14);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout14.setCommitFrequencySec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1044");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setClocksInSync(true);
        hdfsSpout11.deactivate();
        org.apache.hadoop.fs.Path path17 = hdfsSpout11.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(path17);
    }

    @Test
    public void test1045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1045");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setCommitFrequencySec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockDir("hi!");
        org.apache.hadoop.fs.Path path24 = hdfsSpout19.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout19.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setArchiveDir("hi!");
        hdfsSpout14.fail((java.lang.Object) hdfsSpout26);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout30.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout39.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout39.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setCommitFrequencyCount(0);
        hdfsSpout38.fail((java.lang.Object) hdfsSpout49);
        hdfsSpout49.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout49.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.setLockDir("hi!");
        org.apache.hadoop.fs.Path path59 = hdfsSpout54.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout54.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path62 = hdfsSpout61.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout61.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout61.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout67.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout67.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout71.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout73.setClocksInSync(true);
        java.lang.String[] strArray78 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout73.withOutputFields(strArray78);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout61.withOutputFields(strArray78);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout53.withOutputFields(strArray78);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout14.withOutputFields(strArray78);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout82.setReaderType("");
        hdfsSpout9.fail((java.lang.Object) hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNull(path59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNull(path62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(strArray78);
        org.junit.Assert.assertArrayEquals(strArray78, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout84);
    }

    @Test
    public void test1046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1046");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout15.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setLockTimeoutSec((int) (short) 10);
        hdfsSpout14.fail((java.lang.Object) hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
    }

    @Test
    public void test1047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1047");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.withOutputStream("hi!");
        java.lang.Class<?> wildcardClass7 = hdfsSpout0.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1048");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout10.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
    }

    @Test
    public void test1049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1049");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setHdfsUri("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1050");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setCommitFrequencyCount((int) (short) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1051");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setReaderType("");
        hdfsSpout6.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
    }

    @Test
    public void test1052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1052");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout26.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout39.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout48.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout48.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout52.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setClocksInSync(true);
        java.lang.String[] strArray59 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout54.withOutputFields(strArray59);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout45.withOutputFields(strArray59);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout32.withOutputFields(strArray59);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout23.withOutputFields(strArray59);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout12.withOutputFields(strArray59);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout64.setCommitFrequencySec((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout66.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(strArray59);
        org.junit.Assert.assertArrayEquals(strArray59, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout68);
    }

    @Test
    public void test1053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1053");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(100);
        hdfsSpout13.activate();
        hdfsSpout13.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1054");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1055");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        hdfsSpout13.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout17.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path28 = hdfsSpout23.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout23.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setClocksInSync(true);
        java.lang.String[] strArray42 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout37.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout23.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout13.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setMaxOutstanding((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.setCommitFrequencySec((int) (short) 100);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNull(path28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(strArray42);
        org.junit.Assert.assertArrayEquals(strArray42, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
    }

    @Test
    public void test1056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1056");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = hdfsSpout29.getComponentConfiguration();
        org.apache.hadoop.fs.Path path31 = hdfsSpout29.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setArchiveDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector38 = hdfsSpout37.getCollector();
        hdfsSpout18.fail((java.lang.Object) hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNull(strMap30);
        org.junit.Assert.assertNull(path31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNull(spoutOutputCollector38);
    }

    @Test
    public void test1057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1057");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencySec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
    }

    @Test
    public void test1058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1058");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        hdfsSpout6.deactivate();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer10 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout6.declareOutputFields(outputFieldsDeclarer10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1059");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.withOutputStream("hi!");
        org.apache.hadoop.fs.Path path20 = hdfsSpout19.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.withConfigKey("hi!");
        hdfsSpout10.ack((java.lang.Object) hdfsSpout24);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout24.setCommitFrequencySec(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = hdfsSpout30.getComponentConfiguration();
        hdfsSpout30.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setMaxOutstanding((-1));
        hdfsSpout27.fail((java.lang.Object) hdfsSpout38);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout27.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(path20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNull(strMap31);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout43);
    }

    @Test
    public void test1060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1060");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        hdfsSpout8.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1061");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout10.setBadFilesDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1062");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1063");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setCommitFrequencyCount((int) (byte) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1064");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        hdfsSpout0.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout0.setCommitFrequencySec((int) ' ');
        org.apache.hadoop.fs.Path path13 = hdfsSpout12.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
    }

    @Test
    public void test1065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1065");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.hadoop.fs.Path path12 = hdfsSpout10.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1066");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1067");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setReaderType("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1068");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockDir("hi!");
        org.apache.hadoop.fs.Path path24 = hdfsSpout19.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout19.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setSourceDir("hi!");
        hdfsSpout18.fail((java.lang.Object) hdfsSpout28);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout28.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout31);
    }

    @Test
    public void test1069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1069");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.hadoop.fs.Path path12 = hdfsSpout10.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout17.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout17.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout17.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout28.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap39 = hdfsSpout38.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout38.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout42.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout42.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout51.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout51.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout55.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setClocksInSync(true);
        java.lang.String[] strArray62 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout57.withOutputFields(strArray62);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout48.withOutputFields(strArray62);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout38.withOutputFields(strArray62);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout17.withOutputFields(strArray62);
        hdfsSpout10.fail((java.lang.Object) strArray62);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout10.setCommitFrequencyCount((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setArchiveDir("hi!");
        hdfsSpout69.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNull(strMap39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(strArray62);
        org.junit.Assert.assertArrayEquals(strArray62, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
    }

    @Test
    public void test1070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1070");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencySec((int) (short) 0);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = hdfsSpout19.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.setLockTimeoutSec(100);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(strMap20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1071");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setArchiveDir("");
        hdfsSpout6.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1072");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setBadFilesDir("hi!");
        java.lang.Class<?> wildcardClass7 = hdfsSpout4.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1073");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout11.setCommitFrequencyCount((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setIgnoreSuffix("hi!");
        hdfsSpout23.activate();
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
    }

    @Test
    public void test1074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1074");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setCommitFrequencySec(10);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = hdfsSpout23.getComponentConfiguration();
        hdfsSpout23.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setMaxOutstanding(100);
        hdfsSpout14.fail((java.lang.Object) hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(strMap24);
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1075");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout11.setCommitFrequencyCount((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setClocksInSync(false);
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
    }

    @Test
    public void test1076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1076");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1077");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.hadoop.fs.Path path11 = hdfsSpout10.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout10.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
    }

    @Test
    public void test1078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1078");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout0.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout0.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1079");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout3 = hdfsSpout0.setIgnoreSuffix("");
        hdfsSpout0.deactivate();
        hdfsSpout0.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout3);
    }

    @Test
    public void test1080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1080");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setCommitFrequencyCount((int) 'a');
        hdfsSpout5.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout5.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout5.setSourceDir("hi!");
        hdfsSpout12.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1081");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout18.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout24.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout44.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout44.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout57.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout57.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout66.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout66.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout70.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout72.setClocksInSync(true);
        java.lang.String[] strArray77 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout72.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout63.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout50.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout41.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout30.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout17.withOutputFields(strArray77);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector84 = hdfsSpout17.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout17.setMaxOutstanding(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(strArray77);
        org.junit.Assert.assertArrayEquals(strArray77, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNull(spoutOutputCollector84);
        org.junit.Assert.assertNotNull(hdfsSpout86);
    }

    @Test
    public void test1082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1082");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout11.setCommitFrequencyCount((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout21);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout21.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout21.setLockTimeoutSec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout21.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1083");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = hdfsSpout15.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout15.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout15.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout36.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout36.setIgnoreSuffix("hi!");
        hdfsSpout33.fail((java.lang.Object) hdfsSpout36);
        hdfsSpout36.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout36.open(strMap45, topologyContext46, spoutOutputCollector47);
        org.apache.storm.task.TopologyContext topologyContext49 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout24.open(strMap45, topologyContext49, spoutOutputCollector50);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  not found in classpath.");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(strMap45);
        org.junit.Assert.assertNotNull(topologyContext46);
        org.junit.Assert.assertNotNull(spoutOutputCollector47);
        org.junit.Assert.assertNotNull(topologyContext49);
        org.junit.Assert.assertNotNull(spoutOutputCollector50);
    }

    @Test
    public void test1084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1084");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1085");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout16.setCommitFrequencyCount((int) (byte) 10);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = hdfsSpout24.getComponentConfiguration();
        hdfsSpout15.ack((java.lang.Object) hdfsSpout24);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout33.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout33.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setLockDir("hi!");
        hdfsSpout32.ack((java.lang.Object) hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNull(strMap25);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
    }

    @Test
    public void test1086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1086");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1087");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.lang.String[] strArray11 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withOutputFields(strArray11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout14.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector21 = hdfsSpout20.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout20.setLockTimeoutSec((int) '4');
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout36.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout36.setIgnoreSuffix("hi!");
        hdfsSpout33.fail((java.lang.Object) hdfsSpout36);
        hdfsSpout36.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout36.open(strMap45, topologyContext46, spoutOutputCollector47);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout49.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout49.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout53.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout55.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout60.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout60.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout60.setIgnoreSuffix("hi!");
        hdfsSpout57.fail((java.lang.Object) hdfsSpout60);
        hdfsSpout60.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap69 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext70 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector71 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout60.open(strMap69, topologyContext70, spoutOutputCollector71);
        hdfsSpout20.open(strMap24, topologyContext46, spoutOutputCollector71);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout74.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout74.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout80.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout82.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout85.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout85.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout91 = hdfsSpout85.setIgnoreSuffix("hi!");
        hdfsSpout82.fail((java.lang.Object) hdfsSpout85);
        hdfsSpout85.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap94 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext95 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector96 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout85.open(strMap94, topologyContext95, spoutOutputCollector96);
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.open(strMap13, topologyContext46, spoutOutputCollector96);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! not found in classpath.");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(strArray11);
        org.junit.Assert.assertArrayEquals(strArray11, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNull(spoutOutputCollector21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(strMap45);
        org.junit.Assert.assertNotNull(topologyContext46);
        org.junit.Assert.assertNotNull(spoutOutputCollector47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(strMap69);
        org.junit.Assert.assertNotNull(topologyContext70);
        org.junit.Assert.assertNotNull(spoutOutputCollector71);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNotNull(hdfsSpout91);
        org.junit.Assert.assertNotNull(strMap94);
        org.junit.Assert.assertNotNull(topologyContext95);
        org.junit.Assert.assertNotNull(spoutOutputCollector96);
    }

    @Test
    public void test1088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1088");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setMaxOutstanding(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer13 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1089");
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
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1090");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        java.lang.Class<?> wildcardClass13 = hdfsSpout10.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1091");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout18.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout24.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout44.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout44.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout57.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout57.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout66.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout66.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout70.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout72.setClocksInSync(true);
        java.lang.String[] strArray77 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout72.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout63.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout50.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout41.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout30.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout17.withOutputFields(strArray77);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout83.setLockTimeoutSec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout83.setCommitFrequencyCount(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout83.setCommitFrequencyCount((int) (short) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(strArray77);
        org.junit.Assert.assertArrayEquals(strArray77, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout89);
    }

    @Test
    public void test1092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1092");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout15.setSourceDir("");
        org.apache.hadoop.fs.Path path24 = hdfsSpout15.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout15.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setCommitFrequencyCount((int) (short) 0);
        hdfsSpout10.fail((java.lang.Object) hdfsSpout26);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout10.setSourceDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout31);
    }

    @Test
    public void test1093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1093");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setLockTimeoutSec((int) '4');
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout22.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.setIgnoreSuffix("hi!");
        hdfsSpout19.fail((java.lang.Object) hdfsSpout22);
        hdfsSpout22.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout22.open(strMap31, topologyContext32, spoutOutputCollector33);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout35.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout46.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout46.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout46.setIgnoreSuffix("hi!");
        hdfsSpout43.fail((java.lang.Object) hdfsSpout46);
        hdfsSpout46.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap55 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext56 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector57 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout46.open(strMap55, topologyContext56, spoutOutputCollector57);
        hdfsSpout6.open(strMap10, topologyContext32, spoutOutputCollector57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout6.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout61.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout61.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout65.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(strMap31);
        org.junit.Assert.assertNotNull(topologyContext32);
        org.junit.Assert.assertNotNull(spoutOutputCollector33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(strMap55);
        org.junit.Assert.assertNotNull(topologyContext56);
        org.junit.Assert.assertNotNull(spoutOutputCollector57);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
    }

    @Test
    public void test1094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1094");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout2.setHdfsUri("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout2.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
    }

    @Test
    public void test1095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1095");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout7.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout17.setBadFilesDir("");
        hdfsSpout4.fail((java.lang.Object) hdfsSpout17);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout17.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout27.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector36 = hdfsSpout35.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout35.setLockTimeoutSec((int) 'a');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector39 = hdfsSpout35.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout35.setCommitFrequencyCount((-1));
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setIgnoreSuffix("");
        hdfsSpout17.ack((java.lang.Object) hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNull(spoutOutputCollector36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNull(spoutOutputCollector39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
    }

    @Test
    public void test1096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1096");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.withOutputStream("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1097");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1098");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setCommitFrequencySec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout4.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1099");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = hdfsSpout15.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout15.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(strMap18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
    }

    @Test
    public void test1100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1100");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout10.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setClocksInSync(false);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector14 = hdfsSpout13.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNull(spoutOutputCollector14);
    }

    @Test
    public void test1101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1101");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout11.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout11.setLockTimeoutSec((int) ' ');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1102");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout7.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setIgnoreSuffix("");
        hdfsSpout6.fail((java.lang.Object) hdfsSpout19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout23.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap32 = hdfsSpout29.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout29.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout29.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout39.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout39.setCommitFrequencyCount((int) (byte) 10);
        java.util.Map<java.lang.String, java.lang.Object> strMap48 = hdfsSpout47.getComponentConfiguration();
        hdfsSpout38.ack((java.lang.Object) hdfsSpout47);
        hdfsSpout19.ack((java.lang.Object) hdfsSpout47);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout47.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout52.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setCommitFrequencyCount((int) (byte) 0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNull(strMap32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNull(strMap48);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
    }

    @Test
    public void test1103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1103");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((-1));
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1104");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout34.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout34.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setClocksInSync(true);
        java.lang.String[] strArray45 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout40.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout31.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout20.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout20.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout20.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout20.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(strArray45);
        org.junit.Assert.assertArrayEquals(strArray45, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
    }

    @Test
    public void test1105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1105");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setMaxOutstanding((int) (byte) 10);
        hdfsSpout6.fail((java.lang.Object) hdfsSpout25);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer31 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout6.declareOutputFields(outputFieldsDeclarer31);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
    }

    @Test
    public void test1106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1106");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1107");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setLockDir("hi!");
        org.apache.hadoop.fs.Path path17 = hdfsSpout12.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout12.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout12.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.setArchiveDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = hdfsSpout28.getComponentConfiguration();
        hdfsSpout12.fail((java.lang.Object) hdfsSpout28);
        hdfsSpout9.ack((java.lang.Object) hdfsSpout28);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout28.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNull(path17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNull(strMap29);
        org.junit.Assert.assertNotNull(hdfsSpout33);
    }

    @Test
    public void test1108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1108");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1109");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        hdfsSpout13.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout13.setMaxOutstanding((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setLockDir("");
        hdfsSpout4.fail((java.lang.Object) hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1110");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1111");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1112");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setMaxOutstanding((int) (short) 10);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
    }

    @Test
    public void test1113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1113");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setLockDir("hi!");
        org.apache.hadoop.fs.Path path19 = hdfsSpout14.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout14.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout14.setBadFilesDir("");
        hdfsSpout11.ack((java.lang.Object) hdfsSpout23);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout23.setCommitFrequencyCount((int) ' ');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNull(path19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1114");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setLockDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector31 = hdfsSpout30.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout30.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout30.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNull(spoutOutputCollector31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
    }

    @Test
    public void test1115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1115");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1116");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout5.setLockDir("hi!");
        org.apache.hadoop.fs.Path path10 = hdfsSpout5.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout5.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setArchiveDir("hi!");
        hdfsSpout0.fail((java.lang.Object) hdfsSpout12);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout12.setCommitFrequencySec((-1));
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencyCount((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
    }

    @Test
    public void test1117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1117");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setMaxOutstanding((int) ' ');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector23 = hdfsSpout20.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout20.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout20.setCommitFrequencySec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(spoutOutputCollector23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1118");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding(10);
        java.lang.Class<?> wildcardClass15 = hdfsSpout14.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1119");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout10.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1120");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.hadoop.fs.Path path12 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout7.setIgnoreSuffix("hi!");
        hdfsSpout6.fail((java.lang.Object) hdfsSpout14);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout14.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout20.activate();
        hdfsSpout20.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout20.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout26.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout39.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout52.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout52.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout58.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout58.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout65.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout65.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout65.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout71.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout74.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout74.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout80.setClocksInSync(true);
        java.lang.String[] strArray85 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout80.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout71.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout58.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout49.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout90 = hdfsSpout38.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout91 = hdfsSpout25.withOutputFields(strArray85);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout92 = hdfsSpout19.withOutputFields(strArray85);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(strArray85);
        org.junit.Assert.assertArrayEquals(strArray85, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNotNull(hdfsSpout90);
        org.junit.Assert.assertNotNull(hdfsSpout91);
        org.junit.Assert.assertNotNull(hdfsSpout92);
    }

    @Test
    public void test1121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1121");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout11.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout24.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout24.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout24.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout35.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap46 = hdfsSpout45.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout45.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout49.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout49.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout55.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout58.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout58.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout62.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout64.setClocksInSync(true);
        java.lang.String[] strArray69 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout64.withOutputFields(strArray69);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout55.withOutputFields(strArray69);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout45.withOutputFields(strArray69);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout24.withOutputFields(strArray69);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout21.withOutputFields(strArray69);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout21.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout77.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout77.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout81.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout83.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout83.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout87.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout91 = hdfsSpout89.setHdfsUri("");
        hdfsSpout21.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout94 = hdfsSpout21.setSourceDir("hi!");
        hdfsSpout6.fail((java.lang.Object) "hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNull(strMap46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(strArray69);
        org.junit.Assert.assertArrayEquals(strArray69, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNotNull(hdfsSpout91);
        org.junit.Assert.assertNotNull(hdfsSpout94);
    }

    @Test
    public void test1122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1122");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        hdfsSpout6.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1123");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        hdfsSpout13.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout17.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path28 = hdfsSpout23.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout23.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setClocksInSync(true);
        java.lang.String[] strArray42 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout37.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout23.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout13.withOutputFields(strArray42);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.setSourceDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNull(path28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(strArray42);
        org.junit.Assert.assertArrayEquals(strArray42, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
    }

    @Test
    public void test1124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1124");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.hadoop.fs.Path path7 = hdfsSpout6.getLockDirPath();
        org.apache.hadoop.fs.Path path8 = hdfsSpout6.getLockDirPath();
        hdfsSpout6.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(path7);
        org.junit.Assert.assertNull(path8);
    }

    @Test
    public void test1125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1125");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.withConfigKey("hi!");
        org.apache.hadoop.fs.Path path10 = hdfsSpout9.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout9.withOutputStream("");
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = hdfsSpout12.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(strMap13);
    }
}

