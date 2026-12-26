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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer9 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout6.declareOutputFields(outputFieldsDeclarer9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1002");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setCommitFrequencySec((int) '4');
        hdfsSpout11.activate();
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1003");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockDir("hi!");
        org.apache.hadoop.fs.Path path21 = hdfsSpout16.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout16.setLockDir("hi!");
        hdfsSpout23.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout23.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setLockTimeoutSec((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setHdfsUri("");
        hdfsSpout12.fail((java.lang.Object) hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNull(path21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1004");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setSourceDir("hi!");
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout7.setMaxOutstanding((int) '#');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        hdfsSpout6.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) '4');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout13);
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
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setLockDir("hi!");
        org.apache.hadoop.fs.Path path28 = hdfsSpout23.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout23.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setSourceDir("hi!");
        hdfsSpout30.activate();
        hdfsSpout20.fail((java.lang.Object) hdfsSpout30);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout35.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout41.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout48.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout48.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout57.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout57.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout61.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setClocksInSync(true);
        java.lang.String[] strArray68 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout63.withOutputFields(strArray68);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout54.withOutputFields(strArray68);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout41.withOutputFields(strArray68);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout30.withOutputFields(strArray68);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout13.withOutputFields(strArray68);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout13.setClocksInSync(true);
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
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNull(path28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(strArray68);
        org.junit.Assert.assertArrayEquals(strArray68, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
    }

    @Test
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1007");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        hdfsSpout0.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout0.setCommitFrequencySec((int) ' ');
        java.lang.Object obj13 = null;
        hdfsSpout0.ack(obj13);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setMaxOutstanding((int) (byte) 10);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = hdfsSpout16.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout16.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.setBadFilesDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector35 = hdfsSpout30.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout30.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout30.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setCommitFrequencySec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setClocksInSync(false);
        hdfsSpout16.ack((java.lang.Object) hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNull(strMap21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNull(spoutOutputCollector35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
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
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockTimeoutSec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setMaxOutstanding((int) (short) -1);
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
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1009");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setCommitFrequencySec((int) (short) 1);
        org.apache.hadoop.fs.Path path15 = hdfsSpout12.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(path15);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1010");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.hadoop.fs.Path path9 = hdfsSpout4.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout4.getCollector();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout4.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout4.setCommitFrequencySec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1011");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout9.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencyCount(0);
        hdfsSpout8.fail((java.lang.Object) hdfsSpout19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.setCommitFrequencySec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout19.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout19.setBadFilesDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1012");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1013");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setMaxOutstanding((int) ' ');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1014");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.hadoop.fs.Path path9 = hdfsSpout4.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout37.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout37.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout46.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout46.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout52.setClocksInSync(true);
        java.lang.String[] strArray57 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout52.withOutputFields(strArray57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout43.withOutputFields(strArray57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout30.withOutputFields(strArray57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout21.withOutputFields(strArray57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout4.withOutputFields(strArray57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout62.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout62.setLockDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(strArray57);
        org.junit.Assert.assertArrayEquals(strArray57, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer13 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1016");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setReaderType("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout6.getCollector();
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
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1017");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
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
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setLockDir("");
        org.apache.hadoop.fs.Path path11 = hdfsSpout10.getLockDirPath();
        org.apache.hadoop.fs.Path path12 = hdfsSpout10.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
        org.junit.Assert.assertNull(path12);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1019");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        hdfsSpout6.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout6.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout6.setLockTimeoutSec(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1020");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) '4');
        hdfsSpout12.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout12.setReaderType("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1021");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.withOutputStream("");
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
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1022");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setArchiveDir("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer11 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout10.declareOutputFields(outputFieldsDeclarer11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1023");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1024");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector31 = hdfsSpout30.getCollector();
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setLockDir("hi!");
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
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1026");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.withOutputStream("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setLockTimeoutSec((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setIgnoreSuffix("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(strMap7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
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

    @Test
    public void test1028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1028");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.activate();
        hdfsSpout6.ack((java.lang.Object) hdfsSpout9);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        hdfsSpout6.ack((java.lang.Object) hdfsSpout20);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout6.withConfigKey("");
        org.apache.hadoop.fs.Path path24 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(path24);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1030");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
    }

    @Test
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1031");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setClocksInSync(true);
        hdfsSpout13.ack((java.lang.Object) hdfsSpout28);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = hdfsSpout13.getComponentConfiguration();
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
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNull(strMap30);
    }

    @Test
    public void test1032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1032");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) 'a');
        hdfsSpout12.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout12.withConfigKey("hi!");
        hdfsSpout15.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1033");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec((int) (short) 0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1034");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setClocksInSync(true);
        hdfsSpout2.fail((java.lang.Object) true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout2.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1035");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout3 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout4.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout17.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout23.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout39.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setClocksInSync(true);
        java.lang.String[] strArray50 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout45.withOutputFields(strArray50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout36.withOutputFields(strArray50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout23.withOutputFields(strArray50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout14.withOutputFields(strArray50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout3.withOutputFields(strArray50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout3.setLockDir("");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer58 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout3.declareOutputFields(outputFieldsDeclarer58);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout3);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(strArray50);
        org.junit.Assert.assertArrayEquals(strArray50, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
    }

    @Test
    public void test1036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1036");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setReaderType("hi!");
        hdfsSpout16.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout22.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout32.setLockDir("");
        hdfsSpout16.ack((java.lang.Object) hdfsSpout40);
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
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
    }

    @Test
    public void test1037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1037");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setMaxOutstanding((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setLockTimeoutSec((int) (byte) 1);
        hdfsSpout4.activate();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout4.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(spoutOutputCollector11);
    }

    @Test
    public void test1039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1039");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout4.setLockTimeoutSec(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1040");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout11.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.activate();
        hdfsSpout21.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout21.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout27.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout27.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout33.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout33.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout40.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout40.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout53.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout53.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout59.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout59.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout59.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout66.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout66.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout66.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout72.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout75.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout75.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout79.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout81.setClocksInSync(true);
        java.lang.String[] strArray86 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout81.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout72.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout59.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout90 = hdfsSpout50.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout91 = hdfsSpout39.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout92 = hdfsSpout26.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout93 = hdfsSpout20.withOutputFields(strArray86);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout95 = hdfsSpout93.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout97 = hdfsSpout95.setCommitFrequencyCount((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout99 = hdfsSpout95.setMaxOutstanding(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNotNull(strArray86);
        org.junit.Assert.assertArrayEquals(strArray86, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNotNull(hdfsSpout90);
        org.junit.Assert.assertNotNull(hdfsSpout91);
        org.junit.Assert.assertNotNull(hdfsSpout92);
        org.junit.Assert.assertNotNull(hdfsSpout93);
        org.junit.Assert.assertNotNull(hdfsSpout95);
        org.junit.Assert.assertNotNull(hdfsSpout97);
        org.junit.Assert.assertNotNull(hdfsSpout99);
    }

    @Test
    public void test1041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1041");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout13.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout13.withOutputStream("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout13.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout10.withOutputFields(strArray58);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout10.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout66.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout66.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout70.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout72.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout72.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout76.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setHdfsUri("");
        hdfsSpout10.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout83 = hdfsSpout10.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout84.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout84.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout90 = hdfsSpout84.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout92 = hdfsSpout84.setClocksInSync(false);
        hdfsSpout10.ack((java.lang.Object) hdfsSpout92);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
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
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout83);
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(hdfsSpout90);
        org.junit.Assert.assertNotNull(hdfsSpout92);
    }

    @Test
    public void test1042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1042");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout29.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout35.setBadFilesDir("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout35.withOutputFields(strArray62);
        java.util.Map<java.lang.String, java.lang.Object> strMap66 = hdfsSpout35.getComponentConfiguration();
        hdfsSpout28.fail((java.lang.Object) hdfsSpout35);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout28.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setCommitFrequencyCount((int) (short) 0);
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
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
        org.junit.Assert.assertNull(strMap66);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
    }

    @Test
    public void test1044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1044");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout11.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setCommitFrequencySec(100);
        hdfsSpout8.ack((java.lang.Object) hdfsSpout21);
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
        org.junit.Assert.assertNotNull(hdfsSpout23);
    }

    @Test
    public void test1045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1045");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout20.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout26.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout33.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout33.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout42.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout42.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setClocksInSync(true);
        java.lang.String[] strArray53 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout48.withOutputFields(strArray53);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout39.withOutputFields(strArray53);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout26.withOutputFields(strArray53);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout13.withOutputFields(strArray53);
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
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(strArray53);
        org.junit.Assert.assertArrayEquals(strArray53, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout57);
    }

    @Test
    public void test1046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1046");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1047");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setReaderType("");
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
        org.junit.Assert.assertNotNull(hdfsSpout30);
    }

    @Test
    public void test1048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1048");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec(1);
        hdfsSpout13.deactivate();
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
    public void test1049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1049");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout2.getComponentConfiguration();
        org.apache.hadoop.fs.Path path5 = hdfsSpout2.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout2.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setHdfsUri("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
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
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        hdfsSpout13.deactivate();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector17 = hdfsSpout13.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setMaxOutstanding(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout13.setHdfsUri("");
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = hdfsSpout21.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(spoutOutputCollector17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNull(strMap22);
    }

    @Test
    public void test1051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1051");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout6.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
    }

    @Test
    public void test1052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1052");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout30.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout30.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout41.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout41.setIgnoreSuffix("hi!");
        hdfsSpout38.fail((java.lang.Object) hdfsSpout41);
        hdfsSpout41.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext51 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector52 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout41.open(strMap50, topologyContext51, spoutOutputCollector52);
        hdfsSpout10.fail((java.lang.Object) hdfsSpout41);
        org.apache.hadoop.fs.Path path55 = hdfsSpout10.getLockDirPath();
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
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(strMap50);
        org.junit.Assert.assertNotNull(topologyContext51);
        org.junit.Assert.assertNotNull(spoutOutputCollector52);
        org.junit.Assert.assertNull(path55);
    }

    @Test
    public void test1053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1053");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout15.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = hdfsSpout21.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout21.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout21.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setLockDir("hi!");
        org.apache.hadoop.fs.Path path43 = hdfsSpout38.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout38.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setSourceDir("hi!");
        hdfsSpout45.activate();
        hdfsSpout35.fail((java.lang.Object) hdfsSpout45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout50.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout56.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout56.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout63.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout72.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout72.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout76.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setClocksInSync(true);
        java.lang.String[] strArray83 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout78.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout69.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout56.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout45.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout28.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout12.withOutputFields(strArray83);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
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
        org.junit.Assert.assertNull(strMap24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNull(path43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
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
        org.junit.Assert.assertNotNull(hdfsSpout89);
    }

    @Test
    public void test1054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1054");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setLockDir("");
        org.apache.hadoop.fs.Path path11 = hdfsSpout10.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout10.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1056");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setMaxOutstanding((int) (short) 0);
        hdfsSpout22.fail((java.lang.Object) hdfsSpout39);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.setLockDir("hi!");
        org.apache.hadoop.fs.Path path48 = hdfsSpout43.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout43.setLockDir("hi!");
        hdfsSpout50.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout50.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout55.setIgnoreSuffix("");
        hdfsSpout42.ack((java.lang.Object) hdfsSpout57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout42.setLockTimeoutSec((int) ' ');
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNull(path48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout60);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setArchiveDir("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout12.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
    }

    @Test
    public void test1058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1058");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setCommitFrequencySec(100);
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
    public void test1059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1059");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector20 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout11.setMaxOutstanding((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout11.setMaxOutstanding(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(spoutOutputCollector20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
    }

    @Test
    public void test1060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1060");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = hdfsSpout21.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout21.setLockTimeoutSec(100);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout21.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout0.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setHdfsUri("hi!");
        hdfsSpout0.fail((java.lang.Object) "hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout0.withOutputStream("");
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout0.withOutputStream("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNull(strMap22);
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
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout66);
    }

    @Test
    public void test1061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1061");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout6.setMaxOutstanding((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setIgnoreSuffix("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1062");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setSourceDir("");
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
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1063");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout32.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setCommitFrequencyCount((int) (byte) -1);
        hdfsSpout31.fail((java.lang.Object) hdfsSpout44);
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
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
    }

    @Test
    public void test1064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1064");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withConfigKey("");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout0.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
    }

    @Test
    public void test1065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1065");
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
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer27 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout24.declareOutputFields(outputFieldsDeclarer27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
    }

    @Test
    public void test1066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1066");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setArchiveDir("hi!");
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
    public void test1067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1067");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout23.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout23.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout22.ack((java.lang.Object) (byte) 10);
        hdfsSpout7.ack((java.lang.Object) hdfsSpout22);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout35.setCommitFrequencyCount((int) (short) 0);
        hdfsSpout6.fail((java.lang.Object) hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
    }

    @Test
    public void test1068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1068");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        hdfsSpout9.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout9.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setHdfsUri("");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer15 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1069");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.withOutputStream("hi!");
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
    public void test1070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1070");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = hdfsSpout14.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNull(strMap17);
    }

    @Test
    public void test1071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1071");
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
        hdfsSpout8.activate();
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
    }

    @Test
    public void test1072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1072");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1073");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout0.withConfigKey("");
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
    public void test1074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1074");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout19.setMaxOutstanding((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = hdfsSpout24.getComponentConfiguration();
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
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNull(strMap25);
    }

    @Test
    public void test1075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1075");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setCommitFrequencyCount((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setArchiveDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1076");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockTimeoutSec((int) (byte) 0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
    }

    @Test
    public void test1077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1077");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout4.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setSourceDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1078");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockDir("hi!");
        org.apache.hadoop.fs.Path path18 = hdfsSpout13.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setClocksInSync(true);
        java.lang.String[] strArray32 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout27.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout13.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout6.withOutputFields(strArray32);
        hdfsSpout6.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout6.setCommitFrequencySec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(path18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(strArray32);
        org.junit.Assert.assertArrayEquals(strArray32, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout38);
    }

    @Test
    public void test1079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1079");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout0.setLockTimeoutSec((int) 'a');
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
    public void test1080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1080");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout19.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout26.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout35.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setClocksInSync(true);
        java.lang.String[] strArray46 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout41.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout32.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout19.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout10.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout10.setLockTimeoutSec(0);
        hdfsSpout10.deactivate();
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
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(strArray46);
        org.junit.Assert.assertArrayEquals(strArray46, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
    }

    @Test
    public void test1081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1081");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        hdfsSpout0.fail((java.lang.Object) (byte) 0);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout0.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector9);
    }

    @Test
    public void test1082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1082");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout30.withConfigKey("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout37);
    }

    @Test
    public void test1083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1083");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector22 = hdfsSpout21.getCollector();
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
        org.junit.Assert.assertNull(spoutOutputCollector22);
    }

    @Test
    public void test1084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1084");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout7.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setMaxOutstanding((int) ' ');
        hdfsSpout0.ack((java.lang.Object) hdfsSpout19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.setSourceDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1085");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setBadFilesDir("");
        hdfsSpout9.activate();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout9.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setMaxOutstanding((int) (byte) -1);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1086");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.withConfigKey("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout2.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
    }

    @Test
    public void test1087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1087");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout2.setLockTimeoutSec((int) (short) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1088");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setIgnoreSuffix("");
        java.lang.Object obj17 = null;
        hdfsSpout14.ack(obj17);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout14.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1089");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setLockTimeoutSec((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setSourceDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setBadFilesDir("hi!");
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
    public void test1091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1091");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setCommitFrequencyCount((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setMaxOutstanding((int) (short) 10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1092");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setMaxOutstanding((int) (short) 0);
        hdfsSpout22.fail((java.lang.Object) hdfsSpout39);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.setLockDir("hi!");
        org.apache.hadoop.fs.Path path48 = hdfsSpout43.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout43.setLockDir("hi!");
        hdfsSpout50.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout50.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout55.setIgnoreSuffix("");
        hdfsSpout42.ack((java.lang.Object) hdfsSpout57);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout57.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout57.activate();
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNull(path48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout60);
    }

    @Test
    public void test1093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1093");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        hdfsSpout8.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setIgnoreSuffix("hi!");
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
    public void test1094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1094");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setSourceDir("hi!");
        hdfsSpout15.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout15.setArchiveDir("");
        org.apache.hadoop.fs.Path path23 = hdfsSpout15.getLockDirPath();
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
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(path23);
    }

    @Test
    public void test1095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1095");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setCommitFrequencySec((int) (byte) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1096");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setSourceDir("");
        hdfsSpout11.deactivate();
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
    public void test1097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1097");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = hdfsSpout10.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(strMap13);
    }

    @Test
    public void test1098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1098");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setLockTimeoutSec((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1099");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding((-1));
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setLockDir("");
        hdfsSpout19.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout19.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.withConfigKey("");
        org.apache.hadoop.fs.Path path40 = hdfsSpout37.getLockDirPath();
        hdfsSpout19.fail((java.lang.Object) hdfsSpout37);
        hdfsSpout14.fail((java.lang.Object) hdfsSpout19);
        org.apache.hadoop.fs.Path path43 = hdfsSpout19.getLockDirPath();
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
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNull(path40);
        org.junit.Assert.assertNull(path43);
    }

    @Test
    public void test1100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1100");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = hdfsSpout19.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.withOutputStream("");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(strMap20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1101");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setCommitFrequencySec(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1102");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        hdfsSpout6.deactivate();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setCommitFrequencySec((int) (short) 0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1103");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(false);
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
    public void test1104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1104");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setSourceDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1105");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout15.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = hdfsSpout21.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout21.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout21.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setLockDir("hi!");
        org.apache.hadoop.fs.Path path43 = hdfsSpout38.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout38.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setSourceDir("hi!");
        hdfsSpout45.activate();
        hdfsSpout35.fail((java.lang.Object) hdfsSpout45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout50.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout56.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout56.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout63.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout72.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout72.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout76.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout78.setClocksInSync(true);
        java.lang.String[] strArray83 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout78.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout69.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout56.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout45.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout28.withOutputFields(strArray83);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout10.withOutputFields(strArray83);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNull(strMap24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNull(path43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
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
        org.junit.Assert.assertNotNull(hdfsSpout89);
    }

    @Test
    public void test1106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1106");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1107");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = hdfsSpout21.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout21.setLockTimeoutSec(100);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout21.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout0.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setHdfsUri("hi!");
        hdfsSpout0.fail((java.lang.Object) "hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout0.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout64.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout64.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout68.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout70.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout70.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout74.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout74.setLockTimeoutSec((int) (short) 10);
        hdfsSpout74.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout80.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout80.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout84.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout86.setClocksInSync(true);
        java.lang.String[] strArray91 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout92 = hdfsSpout86.withOutputFields(strArray91);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout93 = hdfsSpout74.withOutputFields(strArray91);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout94 = hdfsSpout0.withOutputFields(strArray91);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNull(strMap22);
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
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(strArray91);
        org.junit.Assert.assertArrayEquals(strArray91, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout92);
        org.junit.Assert.assertNotNull(hdfsSpout93);
        org.junit.Assert.assertNotNull(hdfsSpout94);
    }

    @Test
    public void test1108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1108");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout5.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout5.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = hdfsSpout15.getComponentConfiguration();
        org.apache.hadoop.fs.Path path17 = hdfsSpout15.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout22.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout22.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout33.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout33.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap44 = hdfsSpout43.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout43.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout47.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout53.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout56.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout56.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout62.setClocksInSync(true);
        java.lang.String[] strArray67 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout62.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout53.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout43.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout22.withOutputFields(strArray67);
        hdfsSpout15.fail((java.lang.Object) strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout0.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout73.setLockTimeoutSec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout73.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout77.setReaderType("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(strMap16);
        org.junit.Assert.assertNull(path17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNull(strMap44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(strArray67);
        org.junit.Assert.assertArrayEquals(strArray67, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout79);
    }

    @Test
    public void test1109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1109");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        hdfsSpout10.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout12.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = hdfsSpout22.getComponentConfiguration();
        org.apache.hadoop.fs.Path path24 = hdfsSpout22.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout29.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout29.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout40.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout40.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap51 = hdfsSpout50.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout50.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout54.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout63.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout67.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setClocksInSync(true);
        java.lang.String[] strArray74 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout69.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout60.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout50.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout29.withOutputFields(strArray74);
        hdfsSpout22.fail((java.lang.Object) strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout10.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout80.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout80.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout80.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout80.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(strMap23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNull(strMap51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(strArray74);
        org.junit.Assert.assertArrayEquals(strArray74, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout84);
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout88);
    }

    @Test
    public void test1110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1110");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout7.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setMaxOutstanding((int) ' ');
        hdfsSpout0.ack((java.lang.Object) hdfsSpout19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = hdfsSpout27.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout27.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout27.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.setLockTimeoutSec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setCommitFrequencyCount((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.withConfigKey("");
        hdfsSpout0.fail((java.lang.Object) hdfsSpout46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout46.setBadFilesDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNull(strMap30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout49);
    }

    @Test
    public void test1111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1111");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout86.setLockTimeoutSec((int) (short) 0);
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
        org.junit.Assert.assertNotNull(hdfsSpout88);
    }

    @Test
    public void test1112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1112");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = hdfsSpout21.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout21.setLockTimeoutSec(100);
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout21.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout0.withOutputFields(strArray45);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setHdfsUri("hi!");
        hdfsSpout0.fail((java.lang.Object) "hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout0.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setMaxOutstanding((int) (short) 10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNull(strMap22);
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
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
    }

    @Test
    public void test1113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1113");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setBadFilesDir("hi!");
        hdfsSpout5.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
    }

    @Test
    public void test1114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1114");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout17.setCommitFrequencyCount((int) 'a');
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
    public void test1115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1115");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1116");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setClocksInSync(true);
        java.lang.String[] strArray20 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.withOutputFields(strArray20);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout6.withOutputFields(strArray20);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setCommitFrequencyCount(0);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strArray20);
        org.junit.Assert.assertArrayEquals(strArray20, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1117");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout8.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout8.setLockDir("hi!");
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
    public void test1118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1118");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout11.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout22.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = hdfsSpout28.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout28.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout28.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setMaxOutstanding(100);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector40 = hdfsSpout37.getCollector();
        hdfsSpout11.fail((java.lang.Object) hdfsSpout37);
        hdfsSpout11.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNull(strMap31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNull(spoutOutputCollector40);
    }

    @Test
    public void test1119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1119");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector14 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout11.setMaxOutstanding((int) '#');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNull(spoutOutputCollector14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1120");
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
        java.lang.Class<?> wildcardClass19 = hdfsSpout16.getClass();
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
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1121");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.hadoop.fs.Path path9 = hdfsSpout4.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout4.getCollector();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout4.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setMaxOutstanding((int) (byte) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1122");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setCommitFrequencySec((int) 'a');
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
    public void test1123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1123");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setCommitFrequencyCount((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout5.setHdfsUri("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = hdfsSpout5.getComponentConfiguration();
        hdfsSpout5.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(strMap10);
    }

    @Test
    public void test1124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1124");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencyCount((int) (short) 100);
        org.apache.hadoop.fs.Path path20 = hdfsSpout17.getLockDirPath();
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
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(path20);
    }

    @Test
    public void test1125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1125");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout12.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
    }

    @Test
    public void test1126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1126");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout8.setHdfsUri("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout27);
    }

    @Test
    public void test1127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1127");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        hdfsSpout9.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout9.setIgnoreSuffix("");
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = hdfsSpout14.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(strMap15);
    }

    @Test
    public void test1128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1128");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        hdfsSpout6.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1129");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        hdfsSpout10.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1130");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockDir("hi!");
        org.apache.hadoop.fs.Path path18 = hdfsSpout13.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setClocksInSync(true);
        java.lang.String[] strArray32 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout27.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout13.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout6.withOutputFields(strArray32);
        hdfsSpout6.deactivate();
        java.lang.Class<?> wildcardClass37 = hdfsSpout6.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(path18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(strArray32);
        org.junit.Assert.assertArrayEquals(strArray32, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(wildcardClass37);
    }

    @Test
    public void test1131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1131");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout16.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout15.ack((java.lang.Object) (byte) 10);
        hdfsSpout0.ack((java.lang.Object) hdfsSpout15);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setLockDir("hi!");
        org.apache.hadoop.fs.Path path34 = hdfsSpout29.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout29.setIgnoreSuffix("hi!");
        hdfsSpout0.ack((java.lang.Object) "hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout0.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNull(path34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout39);
    }

    @Test
    public void test1132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1132");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setSourceDir("");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout29);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout8.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.withOutputStream("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
    }

    @Test
    public void test1133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1133");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.hadoop.fs.Path path12 = hdfsSpout10.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1134");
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
        hdfsSpout6.close();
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
    }

    @Test
    public void test1135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1135");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setMaxOutstanding((int) '4');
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
        org.junit.Assert.assertNotNull(hdfsSpout37);
    }

    @Test
    public void test1136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1136");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout6.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
    }

    @Test
    public void test1137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1137");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setCommitFrequencySec((int) (byte) 0);
        hdfsSpout11.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
    }

    @Test
    public void test1138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1138");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.hadoop.fs.Path path7 = hdfsSpout6.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout8.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout34.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout34.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout40.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout40.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout47.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout53.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout56.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout56.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout62.setClocksInSync(true);
        java.lang.String[] strArray67 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout62.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout53.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout40.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout31.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout20.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout6.withOutputFields(strArray67);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout6.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(path7);
        org.junit.Assert.assertNotNull(hdfsSpout8);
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
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(strArray67);
        org.junit.Assert.assertArrayEquals(strArray67, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout75);
    }

    @Test
    public void test1139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1139");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        hdfsSpout8.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setLockDir("hi!");
        org.apache.hadoop.fs.Path path20 = hdfsSpout15.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout15.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setMaxOutstanding(1);
        hdfsSpout8.fail((java.lang.Object) hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(path20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1140");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputStream("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout19.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout36.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout45.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setClocksInSync(true);
        java.lang.String[] strArray56 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout51.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout42.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout31.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout10.withOutputFields(strArray56);
        hdfsSpout60.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(strArray56);
        org.junit.Assert.assertArrayEquals(strArray56, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
    }

    @Test
    public void test1141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1141");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setArchiveDir("hi!");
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
    public void test1142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1142");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout10.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setLockTimeoutSec((int) (short) 10);
        hdfsSpout20.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout26.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setClocksInSync(true);
        java.lang.String[] strArray37 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.withOutputFields(strArray37);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout20.withOutputFields(strArray37);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout8.withOutputFields(strArray37);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout8.setCommitFrequencyCount((int) (byte) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(strArray37);
        org.junit.Assert.assertArrayEquals(strArray37, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
    }

    @Test
    public void test1143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1143");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1144");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        hdfsSpout5.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
    }

    @Test
    public void test1145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1145");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.activate();
        hdfsSpout13.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout13.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setCommitFrequencyCount(1);
        hdfsSpout12.fail((java.lang.Object) 1);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer22 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1146");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("");
        hdfsSpout0.deactivate();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout0.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(spoutOutputCollector9);
    }

    @Test
    public void test1147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1147");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setCommitFrequencySec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount((int) (byte) 1);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1148");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector29 = hdfsSpout26.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout26.setLockTimeoutSec((int) (short) 1);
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
        org.junit.Assert.assertNull(spoutOutputCollector29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
    }

    @Test
    public void test1149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1149");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        hdfsSpout6.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1150");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout8.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout18.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = hdfsSpout24.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout24.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout24.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        hdfsSpout17.fail((java.lang.Object) hdfsSpout35);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout17.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout39.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout50.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setIgnoreSuffix("hi!");
        hdfsSpout47.fail((java.lang.Object) hdfsSpout50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout47.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout59.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout59.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout64.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout64.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout64.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout70.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout73.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout73.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout77.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout81 = hdfsSpout79.setClocksInSync(true);
        java.lang.String[] strArray84 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout85 = hdfsSpout79.withOutputFields(strArray84);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout86 = hdfsSpout70.withOutputFields(strArray84);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout87 = hdfsSpout59.withOutputFields(strArray84);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout88 = hdfsSpout17.withOutputFields(strArray84);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout89 = hdfsSpout0.withOutputFields(strArray84);
        org.apache.hadoop.fs.Path path90 = hdfsSpout0.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(strMap13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNull(strMap27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout79);
        org.junit.Assert.assertNotNull(hdfsSpout81);
        org.junit.Assert.assertNotNull(strArray84);
        org.junit.Assert.assertArrayEquals(strArray84, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout85);
        org.junit.Assert.assertNotNull(hdfsSpout86);
        org.junit.Assert.assertNotNull(hdfsSpout87);
        org.junit.Assert.assertNotNull(hdfsSpout88);
        org.junit.Assert.assertNotNull(hdfsSpout89);
        org.junit.Assert.assertNull(path90);
    }

    @Test
    public void test1151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1151");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout16.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.withOutputStream("");
        hdfsSpout15.ack((java.lang.Object) hdfsSpout28);
        hdfsSpout15.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1152");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path11 = hdfsSpout6.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1153");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout43.withConfigKey("");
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
        org.junit.Assert.assertNotNull(hdfsSpout48);
    }

    @Test
    public void test1154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1154");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setIgnoreSuffix("hi!");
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
    public void test1155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1155");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setCommitFrequencySec((int) '#');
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
    }

    @Test
    public void test1156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1156");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout37.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout37.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout43.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout59.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout59.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout65.setClocksInSync(true);
        java.lang.String[] strArray70 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout65.withOutputFields(strArray70);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout56.withOutputFields(strArray70);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout43.withOutputFields(strArray70);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout34.withOutputFields(strArray70);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout11.withOutputFields(strArray70);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout11.setSourceDir("");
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
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(strArray70);
        org.junit.Assert.assertArrayEquals(strArray70, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout77);
    }

    @Test
    public void test1157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1157");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(false);
        hdfsSpout13.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout13.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setClocksInSync(true);
        java.lang.Class<?> wildcardClass21 = hdfsSpout20.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1158");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setCommitFrequencyCount((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1159");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout14.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout23.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setClocksInSync(true);
        java.lang.String[] strArray34 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.withOutputFields(strArray34);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout20.withOutputFields(strArray34);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout10.withOutputFields(strArray34);
        java.util.Map<java.lang.String, java.lang.Object> strMap38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout39.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout50.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setIgnoreSuffix("hi!");
        hdfsSpout47.fail((java.lang.Object) hdfsSpout50);
        hdfsSpout50.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap59 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext60 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector61 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout50.open(strMap59, topologyContext60, spoutOutputCollector61);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout63.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout67.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout71.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout74.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout74.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout74.setIgnoreSuffix("hi!");
        hdfsSpout71.fail((java.lang.Object) hdfsSpout74);
        hdfsSpout74.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap83 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext84 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector85 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout74.open(strMap83, topologyContext84, spoutOutputCollector85);
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout10.open(strMap38, topologyContext60, spoutOutputCollector85);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! not found in classpath.");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(strArray34);
        org.junit.Assert.assertArrayEquals(strArray34, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(strMap38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(strMap59);
        org.junit.Assert.assertNotNull(topologyContext60);
        org.junit.Assert.assertNotNull(spoutOutputCollector61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(strMap83);
        org.junit.Assert.assertNotNull(topologyContext84);
        org.junit.Assert.assertNotNull(spoutOutputCollector85);
    }

    @Test
    public void test1160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1160");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setCommitFrequencySec((int) (byte) 100);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector14 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout6.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNull(spoutOutputCollector14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1161");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector19 = hdfsSpout18.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNull(spoutOutputCollector19);
    }

    @Test
    public void test1162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1162");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setMaxOutstanding(100);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector18 = hdfsSpout15.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setMaxOutstanding((-1));
        hdfsSpout20.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(spoutOutputCollector18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1163");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setIgnoreSuffix("");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer17 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout16.declareOutputFields(outputFieldsDeclarer17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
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
    public void test1164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1164");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setHdfsUri("");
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
    public void test1165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1165");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setReaderType("");
        java.lang.Class<?> wildcardClass9 = hdfsSpout6.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1166");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout15.setReaderType("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector27 = hdfsSpout15.getCollector();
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
        org.junit.Assert.assertNull(spoutOutputCollector27);
    }

    @Test
    public void test1167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1167");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1168");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout12.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout23.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap32 = hdfsSpout29.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout29.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout29.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setIgnoreSuffix("");
        hdfsSpout22.fail((java.lang.Object) "");
        hdfsSpout11.fail((java.lang.Object) "");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNull(strMap32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
    }

    @Test
    public void test1169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1169");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.withOutputStream("");
        org.apache.hadoop.fs.Path path10 = hdfsSpout4.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setCommitFrequencySec((int) (byte) 100);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1170");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1171");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout16.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout15.ack((java.lang.Object) (byte) 10);
        hdfsSpout0.ack((java.lang.Object) hdfsSpout15);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.setLockTimeoutSec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout28.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
    }

    @Test
    public void test1172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1172");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockDir("hi!");
        org.apache.hadoop.fs.Path path18 = hdfsSpout13.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path21 = hdfsSpout20.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout20.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout20.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout26.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setClocksInSync(true);
        java.lang.String[] strArray37 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.withOutputFields(strArray37);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout20.withOutputFields(strArray37);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout11.withOutputFields(strArray37);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(spoutOutputCollector9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(path18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNull(path21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(strArray37);
        org.junit.Assert.assertArrayEquals(strArray37, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout40);
    }

    @Test
    public void test1173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1173");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout31.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setMaxOutstanding((int) (short) 0);
        hdfsSpout22.fail((java.lang.Object) hdfsSpout39);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout39.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout39.setBadFilesDir("");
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
    }

    @Test
    public void test1174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1174");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setIgnoreSuffix("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector17 = hdfsSpout14.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout14.setLockTimeoutSec((int) '4');
        org.apache.hadoop.fs.Path path20 = hdfsSpout19.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNull(spoutOutputCollector17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNull(path20);
    }

    @Test
    public void test1175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1175");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockDir("hi!");
        org.apache.hadoop.fs.Path path21 = hdfsSpout16.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout16.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setCommitFrequencySec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.setLockTimeoutSec((int) (short) 100);
        hdfsSpout15.ack((java.lang.Object) (short) 100);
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
        org.junit.Assert.assertNull(path21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
    }

    @Test
    public void test1176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1176");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector6 = hdfsSpout0.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setHdfsUri("");
        hdfsSpout0.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNull(spoutOutputCollector6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1177");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout38.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout44.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setIgnoreSuffix("");
        hdfsSpout37.fail((java.lang.Object) hdfsSpout50);
        hdfsSpout28.ack((java.lang.Object) hdfsSpout50);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout50.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout50.withConfigKey("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
    }

    @Test
    public void test1178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1178");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector13 = hdfsSpout4.getCollector();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer14 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout4.declareOutputFields(outputFieldsDeclarer14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
        org.junit.Assert.assertNull(spoutOutputCollector13);
    }

    @Test
    public void test1179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1179");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(100);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout8.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setMaxOutstanding(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1180");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockDir("hi!");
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
    public void test1181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1181");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockTimeoutSec((int) (short) -1);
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
    }

    @Test
    public void test1182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1182");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout14.setHdfsUri("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout32);
    }

    @Test
    public void test1183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1183");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.hadoop.fs.Path path7 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(path7);
    }

    @Test
    public void test1184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1184");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout6.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout6.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout16.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.withOutputStream("hi!");
        hdfsSpout15.ack((java.lang.Object) "hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1185");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setSourceDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1186");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.setClocksInSync(true);
        org.apache.hadoop.fs.Path path22 = hdfsSpout21.getLockDirPath();
        hdfsSpout10.ack((java.lang.Object) hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNull(path22);
    }

    @Test
    public void test1187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1187");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout7.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setMaxOutstanding((int) ' ');
        hdfsSpout0.ack((java.lang.Object) hdfsSpout19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.setCommitFrequencyCount((int) (short) 1);
        hdfsSpout22.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1188");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withOutputStream("hi!");
        hdfsSpout12.activate();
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
    public void test1189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1189");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setIgnoreSuffix("hi!");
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
    public void test1190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1190");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withOutputStream("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout19.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout36.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout45.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout49.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setClocksInSync(true);
        java.lang.String[] strArray56 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout51.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout42.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout31.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout10.withOutputFields(strArray56);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout10.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout10.withConfigKey("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(strArray56);
        org.junit.Assert.assertArrayEquals(strArray56, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout64);
    }

    @Test
    public void test1191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1191");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setHdfsUri("");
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
    public void test1192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1192");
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
        hdfsSpout19.activate();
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
    }

    @Test
    public void test1193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1193");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout19.setMaxOutstanding((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setMaxOutstanding((int) (short) 1);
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
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
    }

    @Test
    public void test1194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1194");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.withConfigKey("");
        org.apache.hadoop.fs.Path path11 = hdfsSpout4.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(path11);
    }

    @Test
    public void test1195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1195");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withConfigKey("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout64.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout64.withOutputStream("hi!");
        hdfsSpout64.activate();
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
    public void test1196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1196");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.setIgnoreSuffix("");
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
    public void test1197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1197");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1198");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer11 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout7.declareOutputFields(outputFieldsDeclarer11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
    }

    @Test
    public void test1199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1199");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setMaxOutstanding((int) (short) 0);
        hdfsSpout27.deactivate();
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
    public void test1200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1200");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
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
    }

    @Test
    public void test1201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1201");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout4.setClocksInSync(false);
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
    public void test1202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1202");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
    }

    @Test
    public void test1203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1203");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout10.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = hdfsSpout16.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout16.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout16.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.withConfigKey("");
        hdfsSpout9.fail((java.lang.Object) hdfsSpout27);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout9.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout37.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap49 = hdfsSpout48.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout48.setBadFilesDir("");
        java.lang.Object obj52 = new java.lang.Object();
        hdfsSpout48.fail(obj52);
        hdfsSpout45.fail((java.lang.Object) hdfsSpout48);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout45.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.withOutputStream("");
        hdfsSpout9.fail((java.lang.Object) hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(strMap5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNull(strMap19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNull(strMap49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
    }

    @Test
    public void test1204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1204");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.withOutputStream("hi!");
        hdfsSpout12.fail((java.lang.Object) hdfsSpout27);
        org.apache.hadoop.fs.Path path29 = hdfsSpout12.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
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
        org.junit.Assert.assertNull(path29);
    }

    @Test
    public void test1205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1205");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("");
        org.apache.hadoop.fs.Path path9 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(false);
        hdfsSpout13.activate();
        org.apache.hadoop.fs.Path path17 = hdfsSpout13.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(path17);
    }

    @Test
    public void test1206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1206");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout14.setCommitFrequencySec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout20.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout29.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setCommitFrequencyCount(0);
        hdfsSpout28.fail((java.lang.Object) hdfsSpout39);
        hdfsSpout39.activate();
        hdfsSpout19.ack((java.lang.Object) hdfsSpout39);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout19.setCommitFrequencySec(1);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector45 = hdfsSpout19.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout19.setLockDir("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNull(spoutOutputCollector45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
    }

    @Test
    public void test1207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1207");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setCommitFrequencyCount((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout8.setCommitFrequencyCount((int) (byte) 100);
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
    public void test1208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1208");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1209");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout24.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setLockTimeoutSec((int) '#');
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
    }

    @Test
    public void test1210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1210");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setSourceDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = hdfsSpout27.getComponentConfiguration();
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
        org.junit.Assert.assertNull(strMap28);
    }

    @Test
    public void test1211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1211");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.hadoop.fs.Path path12 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout7.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("hi!");
        hdfsSpout14.activate();
        hdfsSpout4.fail((java.lang.Object) hdfsSpout14);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = hdfsSpout4.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout4.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(path12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNull(strMap19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
    }

    @Test
    public void test1212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1212");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout23.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setSourceDir("");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout29);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout31.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout31.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout47.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout47.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout46.ack((java.lang.Object) (byte) 10);
        hdfsSpout31.ack((java.lang.Object) hdfsSpout46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout31.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout59.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout59.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout63.setArchiveDir("hi!");
        hdfsSpout8.fail((java.lang.Object) "hi!");
        hdfsSpout8.deactivate();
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
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout55);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout65);
    }

    @Test
    public void test1213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1213");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setMaxOutstanding(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1214");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector32 = hdfsSpout28.getCollector();
        hdfsSpout28.deactivate();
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
        org.junit.Assert.assertNull(spoutOutputCollector32);
    }

    @Test
    public void test1215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1215");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setSourceDir("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1216");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout69.setReaderType("");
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
        org.junit.Assert.assertNotNull(hdfsSpout73);
    }

    @Test
    public void test1217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1217");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setReaderType("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1218");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("");
        java.lang.Class<?> wildcardClass18 = hdfsSpout15.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(strMap13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1219");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setMaxOutstanding((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setBadFilesDir("hi!");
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
    public void test1220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1220");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setHdfsUri("");
        hdfsSpout10.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1221");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setBadFilesDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout12.getCollector();
        hdfsSpout12.activate();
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
    public void test1222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1222");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setLockTimeoutSec((int) (byte) 1);
        hdfsSpout4.activate();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout4.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(strMap11);
    }

    @Test
    public void test1223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1223");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount(0);
        hdfsSpout6.ack((java.lang.Object) hdfsSpout11);
        java.lang.Object obj15 = null;
        hdfsSpout6.fail(obj15);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1224");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setCommitFrequencySec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout0.setLockDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = hdfsSpout13.getComponentConfiguration();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout13.getCollector();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = hdfsSpout13.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNull(strMap14);
        org.junit.Assert.assertNull(spoutOutputCollector15);
        org.junit.Assert.assertNull(strMap16);
    }

    @Test
    public void test1225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1225");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setSourceDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = hdfsSpout19.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout19.setClocksInSync(true);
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
    public void test1226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1226");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setArchiveDir("");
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
    }

    @Test
    public void test1227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1227");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setReaderType("");
        hdfsSpout6.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
    }

    @Test
    public void test1228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1228");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout8.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout8.setCommitFrequencySec((int) (short) -1);
        hdfsSpout8.activate();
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
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1229");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector16 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout17.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout28.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout28.setIgnoreSuffix("hi!");
        hdfsSpout25.fail((java.lang.Object) hdfsSpout28);
        hdfsSpout28.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout28.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout28.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout43.setLockDir("hi!");
        org.apache.hadoop.fs.Path path48 = hdfsSpout43.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout43.setLockDir("hi!");
        hdfsSpout50.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout50.withConfigKey("hi!");
        hdfsSpout42.fail((java.lang.Object) hdfsSpout53);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout53.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout56.setClocksInSync(true);
        hdfsSpout11.fail((java.lang.Object) hdfsSpout60);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout11.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(spoutOutputCollector16);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNull(path48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout63);
    }

    @Test
    public void test1230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1230");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setSourceDir("");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer14 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout13.declareOutputFields(outputFieldsDeclarer14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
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
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1231");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout6.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout32.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout38.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout45.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout54.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setClocksInSync(true);
        java.lang.String[] strArray65 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout60.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout51.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout38.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout29.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout18.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout5.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout5.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout6);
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
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(strArray65);
        org.junit.Assert.assertArrayEquals(strArray65, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(hdfsSpout73);
    }

    @Test
    public void test1232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1232");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setBadFilesDir("hi!");
        hdfsSpout14.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout14.setBadFilesDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout17);
    }

    @Test
    public void test1233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1233");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout22.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setClocksInSync(true);
        java.lang.String[] strArray33 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout28.withOutputFields(strArray33);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout19.withOutputFields(strArray33);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout19.setSourceDir("hi!");
        hdfsSpout12.ack((java.lang.Object) "hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(strArray33);
        org.junit.Assert.assertArrayEquals(strArray33, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
    }

    @Test
    public void test1234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1234");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.hadoop.fs.Path path13 = hdfsSpout8.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
    }

    @Test
    public void test1235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1235");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout7.getComponentConfiguration();
        org.apache.hadoop.fs.Path path10 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setClocksInSync(true);
        java.lang.Class<?> wildcardClass13 = hdfsSpout7.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1236");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setCommitFrequencySec(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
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
    public void test1237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1237");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout11.setReaderType("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1238");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.withConfigKey("");
        hdfsSpout6.fail((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout6.setBadFilesDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout16);
    }

    @Test
    public void test1239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1239");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setCommitFrequencySec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.setCommitFrequencyCount((int) (short) 1);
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
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1240");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1241");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setLockTimeoutSec((int) '#');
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
    public void test1242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1242");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout14.setReaderType("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout30);
    }

    @Test
    public void test1243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1243");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.withConfigKey("hi!");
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
    }

    @Test
    public void test1244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1244");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("hi!");
        hdfsSpout11.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout11.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(false);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1245");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        hdfsSpout9.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout9.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector15 = hdfsSpout14.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNull(spoutOutputCollector15);
    }

    @Test
    public void test1246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1246");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout10.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.withConfigKey("");
        org.apache.hadoop.fs.Path path25 = hdfsSpout22.getLockDirPath();
        hdfsSpout4.fail((java.lang.Object) hdfsSpout22);
        org.apache.hadoop.fs.Path path27 = hdfsSpout22.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout14);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNull(path25);
        org.junit.Assert.assertNull(path27);
    }

    @Test
    public void test1247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1247");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        hdfsSpout8.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setArchiveDir("");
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
    public void test1248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1248");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.hadoop.fs.Path path9 = hdfsSpout4.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout4.getCollector();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout4.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setLockDir("hi!");
        org.apache.hadoop.fs.Path path23 = hdfsSpout18.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout18.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout18.setMaxOutstanding((int) '#');
        hdfsSpout18.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout18.setCommitFrequencySec((int) ' ');
        hdfsSpout17.ack((java.lang.Object) hdfsSpout30);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout17.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setHdfsUri("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(path23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
    }

    @Test
    public void test1249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1249");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(true);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector16 = hdfsSpout15.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout15.setHdfsUri("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(spoutOutputCollector16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
    }

    @Test
    public void test1250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1250");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setSourceDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = hdfsSpout19.getComponentConfiguration();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = hdfsSpout19.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setMaxOutstanding((int) (short) 10);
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
        org.junit.Assert.assertNull(strMap21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
    }

    @Test
    public void test1251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1251");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout16.setCommitFrequencyCount((int) (byte) 10);
        hdfsSpout15.ack((java.lang.Object) (byte) 10);
        hdfsSpout0.ack((java.lang.Object) hdfsSpout15);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout31.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout31.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout37.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout37.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout46.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout46.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout52 = hdfsSpout50.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout52.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout52.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path57 = hdfsSpout52.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout52.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout60.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = hdfsSpout60.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout64.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout66.setClocksInSync(true);
        java.lang.String[] strArray71 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout72 = hdfsSpout66.withOutputFields(strArray71);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout52.withOutputFields(strArray71);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout43.withOutputFields(strArray71);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout0.withOutputFields(strArray71);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout52);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNull(path57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(strArray71);
        org.junit.Assert.assertArrayEquals(strArray71, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout72);
        org.junit.Assert.assertNotNull(hdfsSpout73);
        org.junit.Assert.assertNotNull(hdfsSpout74);
        org.junit.Assert.assertNotNull(hdfsSpout75);
    }

    @Test
    public void test1252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1252");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setSourceDir("");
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
    }

    @Test
    public void test1253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1253");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout7.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(path8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1254");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) (byte) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setCommitFrequencySec((int) (short) 0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("");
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
    public void test1255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1255");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setMaxOutstanding(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout9.setArchiveDir("");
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
    public void test1256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1256");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setCommitFrequencyCount((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout8.withOutputStream("");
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
    public void test1257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1257");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setMaxOutstanding((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setClocksInSync(true);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1258");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setCommitFrequencyCount((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setMaxOutstanding(0);
        hdfsSpout6.ack((java.lang.Object) hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1259");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.hadoop.fs.Path path9 = hdfsSpout4.getLockDirPath();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector10 = hdfsSpout4.getCollector();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout4.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout4.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout18.setLockDir("hi!");
        org.apache.hadoop.fs.Path path23 = hdfsSpout18.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout18.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout18.setMaxOutstanding((int) '#');
        hdfsSpout18.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout18.setCommitFrequencySec((int) ' ');
        hdfsSpout17.ack((java.lang.Object) hdfsSpout30);
        hdfsSpout30.activate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path9);
        org.junit.Assert.assertNull(spoutOutputCollector10);
        org.junit.Assert.assertNull(spoutOutputCollector11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(path23);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout30);
    }

    @Test
    public void test1260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1260");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setLockTimeoutSec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setHdfsUri("hi!");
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
    public void test1261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1261");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setClocksInSync(false);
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
    }

    @Test
    public void test1262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1262");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
    }

    @Test
    public void test1263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1263");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setCommitFrequencySec((int) (byte) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setSourceDir("hi!");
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
    public void test1264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1264");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setLockTimeoutSec((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setCommitFrequencySec(10);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1265");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout11.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setMaxOutstanding((int) 'a');
        hdfsSpout10.ack((java.lang.Object) hdfsSpout23);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout10.setLockTimeoutSec((int) 'a');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNull(path5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNull(path8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1266");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        hdfsSpout10.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout12.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = hdfsSpout22.getComponentConfiguration();
        org.apache.hadoop.fs.Path path24 = hdfsSpout22.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setMaxOutstanding((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout22.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout29.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout29.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout29.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout40.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout40.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout48.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap51 = hdfsSpout50.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout50.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout54.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout63.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout63.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout67.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout69.setClocksInSync(true);
        java.lang.String[] strArray74 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout75 = hdfsSpout69.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout76 = hdfsSpout60.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout77 = hdfsSpout50.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout78 = hdfsSpout29.withOutputFields(strArray74);
        hdfsSpout22.fail((java.lang.Object) strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout80 = hdfsSpout10.withOutputFields(strArray74);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout82 = hdfsSpout80.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout84 = hdfsSpout82.setArchiveDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNull(strMap23);
        org.junit.Assert.assertNull(path24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout46);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNull(strMap51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout56);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNotNull(strArray74);
        org.junit.Assert.assertArrayEquals(strArray74, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout75);
        org.junit.Assert.assertNotNull(hdfsSpout76);
        org.junit.Assert.assertNotNull(hdfsSpout77);
        org.junit.Assert.assertNotNull(hdfsSpout78);
        org.junit.Assert.assertNotNull(hdfsSpout80);
        org.junit.Assert.assertNotNull(hdfsSpout82);
        org.junit.Assert.assertNotNull(hdfsSpout84);
    }

    @Test
    public void test1267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1267");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout13.withConfigKey("hi!");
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
    }

    @Test
    public void test1268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1268");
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
        hdfsSpout17.deactivate();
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
    }

    @Test
    public void test1269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1269");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout6.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout29.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout32.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout36.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout38.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout45.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout45.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout54.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout54.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout62 = hdfsSpout60.setClocksInSync(true);
        java.lang.String[] strArray65 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout66 = hdfsSpout60.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout51.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout38.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout29.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout18.withOutputFields(strArray65);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout5.withOutputFields(strArray65);
        org.apache.hadoop.fs.Path path72 = hdfsSpout5.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout74 = hdfsSpout5.setCommitFrequencySec((int) (short) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout6);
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
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout38);
        org.junit.Assert.assertNotNull(hdfsSpout40);
        org.junit.Assert.assertNotNull(hdfsSpout42);
        org.junit.Assert.assertNotNull(hdfsSpout44);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout54);
        org.junit.Assert.assertNotNull(hdfsSpout58);
        org.junit.Assert.assertNotNull(hdfsSpout60);
        org.junit.Assert.assertNotNull(hdfsSpout62);
        org.junit.Assert.assertNotNull(strArray65);
        org.junit.Assert.assertArrayEquals(strArray65, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout66);
        org.junit.Assert.assertNotNull(hdfsSpout67);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(hdfsSpout71);
        org.junit.Assert.assertNull(path72);
        org.junit.Assert.assertNotNull(hdfsSpout74);
    }

    @Test
    public void test1270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1270");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout29.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout29.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout33.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout35.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout35.setBadFilesDir("hi!");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout35.withOutputFields(strArray62);
        java.util.Map<java.lang.String, java.lang.Object> strMap66 = hdfsSpout35.getComponentConfiguration();
        hdfsSpout28.fail((java.lang.Object) hdfsSpout35);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout69 = hdfsSpout28.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout71 = hdfsSpout28.setHdfsUri("");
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout39);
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
        org.junit.Assert.assertNull(strMap66);
        org.junit.Assert.assertNotNull(hdfsSpout69);
        org.junit.Assert.assertNotNull(hdfsSpout71);
    }

    @Test
    public void test1271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1271");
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
        org.apache.hadoop.fs.Path path20 = hdfsSpout11.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout11.setCommitFrequencySec(100);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(path20);
        org.junit.Assert.assertNotNull(hdfsSpout22);
    }

    @Test
    public void test1272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1272");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout10.setClocksInSync(false);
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
    public void test1273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1273");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1274");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.setLockDir("hi!");
        org.apache.hadoop.fs.Path path18 = hdfsSpout13.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout13.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout21.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout21.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout27.setClocksInSync(true);
        java.lang.String[] strArray32 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout33 = hdfsSpout27.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout13.withOutputFields(strArray32);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = hdfsSpout6.withOutputFields(strArray32);
        hdfsSpout6.deactivate();
        org.apache.hadoop.fs.Path path37 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNull(path18);
        org.junit.Assert.assertNotNull(hdfsSpout20);
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout25);
        org.junit.Assert.assertNotNull(hdfsSpout27);
        org.junit.Assert.assertNotNull(hdfsSpout29);
        org.junit.Assert.assertNotNull(strArray32);
        org.junit.Assert.assertArrayEquals(strArray32, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout33);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNull(path37);
    }

    @Test
    public void test1275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1275");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("");
        hdfsSpout6.deactivate();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
    }

    @Test
    public void test1276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1276");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setLockDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNull(strMap11);
    }

    @Test
    public void test1277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1277");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.setClocksInSync(false);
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
    public void test1278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1278");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("");
        org.apache.hadoop.fs.Path path10 = hdfsSpout9.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout9.withOutputStream("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNull(path10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
    }

    @Test
    public void test1279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1279");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withOutputStream("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout12.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout12.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.setMaxOutstanding(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNull(path13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1280");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setReaderType("");
        hdfsSpout12.deactivate();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer18 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout12.declareOutputFields(outputFieldsDeclarer18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declareStream(String, org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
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
    public void test1281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1281");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setLockDir("");
        hdfsSpout11.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout11.setCommitFrequencySec((int) (short) 0);
        org.apache.hadoop.fs.Path path17 = hdfsSpout16.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout16.setBadFilesDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout16);
        org.junit.Assert.assertNull(path17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
    }

    @Test
    public void test1282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1282");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setHdfsUri("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
    }

    @Test
    public void test1283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1283");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout9.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencyCount(0);
        hdfsSpout8.fail((java.lang.Object) hdfsSpout19);
        hdfsSpout19.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout24.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.setLockDir("hi!");
        org.apache.hadoop.fs.Path path29 = hdfsSpout24.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout24.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path32 = hdfsSpout31.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout31.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout31.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout37.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout37.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setClocksInSync(true);
        java.lang.String[] strArray48 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout43.withOutputFields(strArray48);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout31.withOutputFields(strArray48);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout51 = hdfsSpout23.withOutputFields(strArray48);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout51.setReaderType("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(hdfsSpout19);
        org.junit.Assert.assertNotNull(hdfsSpout23);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNull(path29);
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNull(path32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
        org.junit.Assert.assertNotNull(hdfsSpout37);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(hdfsSpout45);
        org.junit.Assert.assertNotNull(strArray48);
        org.junit.Assert.assertArrayEquals(strArray48, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(hdfsSpout51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
    }

    @Test
    public void test1284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1284");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        hdfsSpout8.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setArchiveDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector12 = hdfsSpout8.getCollector();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNull(spoutOutputCollector12);
    }

    @Test
    public void test1285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1285");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setBadFilesDir("");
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
    public void test1286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1286");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        hdfsSpout10.activate();
        hdfsSpout10.deactivate();
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer13 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout10.declareOutputFields(outputFieldsDeclarer13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
    }

    @Test
    public void test1287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1287");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.withConfigKey("");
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
    public void test1288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1288");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout10.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setIgnoreSuffix("");
        hdfsSpout10.fail((java.lang.Object) hdfsSpout31);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout31.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout34.setSourceDir("");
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
        org.junit.Assert.assertNotNull(hdfsSpout31);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout36);
    }

    @Test
    public void test1289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1289");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount((int) '4');
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
    }

    @Test
    public void test1290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1290");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector16 = hdfsSpout11.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout11.setArchiveDir("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNull(spoutOutputCollector7);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout11);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNull(spoutOutputCollector16);
        org.junit.Assert.assertNotNull(hdfsSpout18);
    }

    @Test
    public void test1291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1291");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout15.setBadFilesDir("");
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
    }

    @Test
    public void test1292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1292");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout2.withOutputStream("");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
    }

    @Test
    public void test1293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1293");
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
        hdfsSpout71.activate();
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
    public void test1294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1294");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setCommitFrequencyCount((int) (short) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1295");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("");
        hdfsSpout10.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setCommitFrequencyCount((int) (short) -1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout13);
    }

    @Test
    public void test1296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1296");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout12.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout12.setLockTimeoutSec((int) (short) 0);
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
    }

    @Test
    public void test1297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1297");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setHdfsUri("hi!");
        java.lang.Class<?> wildcardClass11 = hdfsSpout8.getClass();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1298");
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
        org.apache.hadoop.fs.Path path31 = hdfsSpout28.getLockDirPath();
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
        org.junit.Assert.assertNull(path31);
    }

    @Test
    public void test1299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1299");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
    }

    @Test
    public void test1300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1300");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        hdfsSpout6.deactivate();
        org.apache.hadoop.fs.Path path10 = hdfsSpout6.getLockDirPath();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(path10);
    }

    @Test
    public void test1301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1301");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout10.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout10.setLockTimeoutSec(10);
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
        org.junit.Assert.assertNotNull(hdfsSpout29);
    }

    @Test
    public void test1302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1302");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setClocksInSync(false);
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
    public void test1303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1303");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setArchiveDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNull(strMap4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNull(strMap9);
    }

    @Test
    public void test1304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1304");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout5.setBadFilesDir("hi!");
        org.apache.storm.topology.OutputFieldsDeclarer outputFieldsDeclarer8 = null;
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout5.declareOutputFields(outputFieldsDeclarer8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.topology.OutputFieldsDeclarer.declare(org.apache.storm.tuple.Fields)\" because \"declarer\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNull(strMap3);
        org.junit.Assert.assertNotNull(hdfsSpout5);
        org.junit.Assert.assertNotNull(hdfsSpout7);
    }

    @Test
    public void test1305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1305");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setCommitFrequencyCount((int) (byte) 1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
    }

    @Test
    public void test1306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1306");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.setBadFilesDir("hi!");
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
    public void test1307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1307");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout6.setLockDir("hi!");
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout10);
        org.junit.Assert.assertNotNull(hdfsSpout12);
        org.junit.Assert.assertNotNull(hdfsSpout14);
    }

    @Test
    public void test1308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1308");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setClocksInSync(true);
        java.lang.String[] strArray20 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.withOutputFields(strArray20);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout6.withOutputFields(strArray20);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout22.setCommitFrequencyCount(1);
        org.junit.Assert.assertNotNull(hdfsSpout0);
        org.junit.Assert.assertNotNull(hdfsSpout2);
        org.junit.Assert.assertNotNull(hdfsSpout4);
        org.junit.Assert.assertNotNull(hdfsSpout6);
        org.junit.Assert.assertNotNull(hdfsSpout8);
        org.junit.Assert.assertNotNull(hdfsSpout9);
        org.junit.Assert.assertNotNull(hdfsSpout13);
        org.junit.Assert.assertNotNull(hdfsSpout15);
        org.junit.Assert.assertNotNull(hdfsSpout17);
        org.junit.Assert.assertNotNull(strArray20);
        org.junit.Assert.assertArrayEquals(strArray20, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout21);
        org.junit.Assert.assertNotNull(hdfsSpout22);
        org.junit.Assert.assertNotNull(hdfsSpout24);
        org.junit.Assert.assertNotNull(hdfsSpout26);
    }

    @Test
    public void test1309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1309");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout8.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout8.setArchiveDir("");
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
    public void test1310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopRaw2.test1310");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout13.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout13.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout19.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout26.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout26.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout35.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = hdfsSpout35.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = hdfsSpout39.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout41.setClocksInSync(true);
        java.lang.String[] strArray46 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout41.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout32.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout19.withOutputFields(strArray46);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = hdfsSpout10.withOutputFields(strArray46);
        java.util.Map<java.lang.String, java.lang.Object> strMap51 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext52 = null;
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout53.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout53.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout59 = hdfsSpout57.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = hdfsSpout59.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout63 = hdfsSpout61.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout64 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout64.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout68 = hdfsSpout64.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout70 = hdfsSpout64.setIgnoreSuffix("hi!");
        hdfsSpout61.fail((java.lang.Object) hdfsSpout64);
        hdfsSpout64.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap73 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext74 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector75 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout64.open(strMap73, topologyContext74, spoutOutputCollector75);
        // The following exception was thrown during execution in test generation
        try {
            hdfsSpout50.open(strMap51, topologyContext52, spoutOutputCollector75);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.task.TopologyContext.getThisTaskId()\" because \"context\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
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
        org.junit.Assert.assertNotNull(hdfsSpout28);
        org.junit.Assert.assertNotNull(hdfsSpout30);
        org.junit.Assert.assertNotNull(hdfsSpout32);
        org.junit.Assert.assertNotNull(hdfsSpout34);
        org.junit.Assert.assertNotNull(hdfsSpout35);
        org.junit.Assert.assertNotNull(hdfsSpout39);
        org.junit.Assert.assertNotNull(hdfsSpout41);
        org.junit.Assert.assertNotNull(hdfsSpout43);
        org.junit.Assert.assertNotNull(strArray46);
        org.junit.Assert.assertArrayEquals(strArray46, new java.lang.String[] { "hi!", "" });
        org.junit.Assert.assertNotNull(hdfsSpout47);
        org.junit.Assert.assertNotNull(hdfsSpout48);
        org.junit.Assert.assertNotNull(hdfsSpout49);
        org.junit.Assert.assertNotNull(hdfsSpout50);
        org.junit.Assert.assertNotNull(strMap51);
        org.junit.Assert.assertNotNull(hdfsSpout53);
        org.junit.Assert.assertNotNull(hdfsSpout57);
        org.junit.Assert.assertNotNull(hdfsSpout59);
        org.junit.Assert.assertNotNull(hdfsSpout61);
        org.junit.Assert.assertNotNull(hdfsSpout63);
        org.junit.Assert.assertNotNull(hdfsSpout64);
        org.junit.Assert.assertNotNull(hdfsSpout68);
        org.junit.Assert.assertNotNull(hdfsSpout70);
        org.junit.Assert.assertNotNull(strMap73);
        org.junit.Assert.assertNotNull(topologyContext74);
        org.junit.Assert.assertNotNull(spoutOutputCollector75);
    }
}

