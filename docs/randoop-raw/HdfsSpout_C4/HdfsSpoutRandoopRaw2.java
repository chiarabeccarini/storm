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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector13 = hdfsSpout10.getCollector();
        java.lang.Class<?> wildcardClass14 = hdfsSpout10.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(spoutOutputCollector13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1002");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockTimeoutSec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setCommitFrequencyCount((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setCommitFrequencySec(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setCommitFrequencySec((int) (byte) 10);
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
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1003");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = hdfsSpout24.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout24.setLockDir("");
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
        org.junit.Assert.assertNull(strMap25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1004");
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
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer26 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout25.declareOutputFields(outputFieldsDeclarer26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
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
    }

    @Test
    public void test1005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1005");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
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
    public void test1006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1006");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setCommitFrequencyCount((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.withConfigKey("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = hdfsSpout22.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout28.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout41.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout54.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout60.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout60.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout67.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout67.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout67.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout73.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout76.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout76.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout80.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout82.setClocksInSync(true);
        java.lang.String[] strArray87 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout82.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout73.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout90 = hdfsSpout60.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout91 = hdfsSpout51.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout92 = hdfsSpout40.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout93 = hdfsSpout22.withOutputFields(strArray87);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout94 = hdfsSpout15.withOutputFields(strArray87);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNull(strMap25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(strArray87);
        org.junit.Assert.assertArrayEquals(strArray87, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNotNull(hdfsSpout90);
        org.junit.Assert.assertNotNull(hdfsSpout91);
        org.junit.Assert.assertNotNull(hdfsSpout92);
        org.junit.Assert.assertNotNull(hdfsSpout93);
        org.junit.Assert.assertNotNull(hdfsSpout94);
    }

    @Test
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1007");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setLockTimeoutSec((int) (short) 0);
        hdfsSpout9.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
    }

    @Test
    public void test1008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1008");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout2.getComponentConfiguration();
        org.apache.hadoop.fs.Path path5 = hdfsSpout2.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout2.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setIgnoreSuffix("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout7.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setArchiveDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector13 = hdfsSpout12.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(spoutOutputCollector13);
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1009");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setLockTimeoutSec((int) (byte) 1);
        hdfsSpout4.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1010");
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
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1011");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setReaderType("hi!");
        org.apache.hadoop.fs.Path path20 = hdfsSpout19.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout21.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout21.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setIgnoreSuffix("");
        hdfsSpout19.fail((java.lang.Object) hdfsSpout33);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout19.setSourceDir("hi!");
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
        org.junit.Assert.assertNull(path20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1012");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setBadFilesDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout12.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(spoutOutputCollector15);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1013");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setCommitFrequencySec((int) '#');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(path8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1014");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout7.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.setLockTimeoutSec(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout7.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setCommitFrequencySec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout13.withConfigKey("");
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
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1016");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setMaxOutstanding(1);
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
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1017");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setCommitFrequencySec((int) (short) 100);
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
    public void test1018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1018");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1019");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout2.getComponentConfiguration();
        org.apache.hadoop.fs.Path path5 = hdfsSpout2.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout2.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setMaxOutstanding(0);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer10 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout9.declareOutputFields(outputFieldsDeclarer10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"<parameter1>\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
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
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = hdfsSpout27.getComponentConfiguration();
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
        org.junit.Assert.assertNull(strMap28);
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1021");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1022");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.withOutputStream("hi!");
        java.lang.Object obj15 = null;
        hdfsSpout8.ack(obj15);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1023");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout8.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setHdfsUri("");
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
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1024");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setCommitFrequencyCount((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout27.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout27.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.withOutputStream("");
        hdfsSpout18.fail((java.lang.Object) hdfsSpout33);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout18.setReaderType("");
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
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout38);
    }

    @Test
    public void test1025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1025");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("hi!");
        java.lang.Object obj10 = null;
        hdfsSpout0.fail(obj10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(strMap5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
    }

    @Test
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1026");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setMaxOutstanding((int) (short) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1027");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencyCount((int) (short) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout4.setLockTimeoutSec((int) (short) 10);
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
    public void test1029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1029");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout11.setLockTimeoutSec(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1030");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockTimeoutSec(100);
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
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1031");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        hdfsSpout14.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }
}

