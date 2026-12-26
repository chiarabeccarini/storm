package org.apache.storm.hdfs.spout.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class HdfsSpoutRandoopErrorRaw0 {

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
    public void test001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test001");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.close();
    }

    @Test
    public void test002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test002");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test003");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test004");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test005");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test006");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setArchiveDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.close();
    }

    @Test
    public void test007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test007");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test008");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test009");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.nextTuple();
    }

    @Test
    public void test010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test010");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test011");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.nextTuple();
    }

    @Test
    public void test012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test012");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test013");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (byte) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test014");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test015");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test016");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (byte) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test017");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test018");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test019");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.hadoop.fs.Path path7 = hdfsSpout0.getLockDirPath();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test020");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test021");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout2.open(strMap7, topologyContext8, spoutOutputCollector9);
    }

    @Test
    public void test022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test022");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec((int) (byte) -1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test023");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test024");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test025");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test026");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test027");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test028");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test029");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test030");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        hdfsSpout10.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test031");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setLockTimeoutSec(100);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.nextTuple();
    }

    @Test
    public void test032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test032");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test033");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withConfigKey("");
        org.apache.hadoop.fs.Path path15 = hdfsSpout12.getLockDirPath();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test034");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test035");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout6.getCollector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test036");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test037");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setHdfsUri("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test038");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout24.nextTuple();
    }

    @Test
    public void test039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test039");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencySec((int) '#');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test040");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setMaxOutstanding((int) ' ');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test041");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector11 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout6.setReaderType("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.close();
    }

    @Test
    public void test042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test042");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setClocksInSync(false);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test043");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test044");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setCommitFrequencySec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout0.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.nextTuple();
    }

    @Test
    public void test045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test045");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test046");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec((int) (byte) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withOutputStream("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test047");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test048");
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
        hdfsSpout50.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout50.nextTuple();
    }

    @Test
    public void test049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test049");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout7.getComponentConfiguration();
        org.apache.hadoop.fs.Path path10 = hdfsSpout7.getLockDirPath();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout7.close();
    }

    @Test
    public void test050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test050");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setCommitFrequencyCount((int) (byte) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout19.nextTuple();
    }

    @Test
    public void test051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test051");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setBadFilesDir("");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout23);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout23.close();
    }

    @Test
    public void test052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test052");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setCommitFrequencyCount(0);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout16.nextTuple();
    }

    @Test
    public void test053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test053");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(100);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test054");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setMaxOutstanding((int) ' ');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.close();
    }

    @Test
    public void test055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test055");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setClocksInSync(true);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.nextTuple();
    }

    @Test
    public void test056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test056");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        hdfsSpout10.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test057");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test058");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setMaxOutstanding(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout9.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setBadFilesDir("");
        hdfsSpout8.ack((java.lang.Object) hdfsSpout23);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test059");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test060");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test061");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.close();
    }

    @Test
    public void test062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test062");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = hdfsSpout10.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test063");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout18.nextTuple();
    }

    @Test
    public void test064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test064");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.open(strMap7, topologyContext8, spoutOutputCollector9);
    }

    @Test
    public void test065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test065");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding((int) (short) 0);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.nextTuple();
    }

    @Test
    public void test066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test066");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test067");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout9.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout9.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout9.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.withConfigKey("");
        hdfsSpout6.ack((java.lang.Object) hdfsSpout19);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test068");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout16.close();
    }

    @Test
    public void test069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test069");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout26.nextTuple();
    }

    @Test
    public void test070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test070");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = hdfsSpout0.getComponentConfiguration();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test071");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test072");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test073");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setHdfsUri("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test074");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.close();
    }

    @Test
    public void test075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test075");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test076");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setHdfsUri("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.nextTuple();
    }

    @Test
    public void test077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test077");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout9.close();
    }

    @Test
    public void test078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test078");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.nextTuple();
    }

    @Test
    public void test079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test079");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test080");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setBadFilesDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test081");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = hdfsSpout0.getComponentConfiguration();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test082");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(0);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test083");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout10.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout16.setCommitFrequencyCount((int) (short) 1);
        org.apache.hadoop.fs.Path path21 = hdfsSpout16.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout16.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout24.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout28 = hdfsSpout24.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout28.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout30.setClocksInSync(true);
        java.lang.String[] strArray35 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout30.withOutputFields(strArray35);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout37 = hdfsSpout16.withOutputFields(strArray35);
        hdfsSpout0.fail((java.lang.Object) hdfsSpout37);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test084");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.nextTuple();
    }

    @Test
    public void test085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test085");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setIgnoreSuffix("");
        hdfsSpout15.ack((java.lang.Object) hdfsSpout19);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.nextTuple();
    }

    @Test
    public void test086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test086");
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
        hdfsSpout15.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.close();
    }

    @Test
    public void test087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test087");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout28.setIgnoreSuffix("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout32.close();
    }

    @Test
    public void test088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test088");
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
        hdfsSpout15.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout26.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout30 = hdfsSpout26.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = hdfsSpout26.setIgnoreSuffix("hi!");
        hdfsSpout23.fail((java.lang.Object) hdfsSpout26);
        hdfsSpout26.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout26.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout26.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout38.setBadFilesDir("");
        hdfsSpout10.ack((java.lang.Object) hdfsSpout42);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test089");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout41.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setClocksInSync(true);
        java.lang.String[] strArray52 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout38.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout25.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout14.withOutputFields(strArray52);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout56.nextTuple();
    }

    @Test
    public void test090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test090");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout2.setMaxOutstanding((int) 'a');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test091");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test092");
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
        hdfsSpout15.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout15.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout23.close();
    }

    @Test
    public void test093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test093");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencySec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.withOutputStream("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.nextTuple();
    }

    @Test
    public void test094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test094");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout80.close();
    }

    @Test
    public void test095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test095");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout0.setCommitFrequencySec((int) 'a');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test096");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout60.close();
    }

    @Test
    public void test097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test097");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test098");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setLockTimeoutSec((int) (byte) 100);
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setLockTimeoutSec((int) '#');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test099");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout10.setArchiveDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test100");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setMaxOutstanding(0);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test101");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout36.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout36.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout42 = hdfsSpout40.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout44 = hdfsSpout42.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout46 = hdfsSpout44.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout46.setLockTimeoutSec((int) '4');
        hdfsSpout35.fail((java.lang.Object) hdfsSpout46);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout35.nextTuple();
    }

    @Test
    public void test102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test102");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setClocksInSync(true);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test103");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withOutputStream("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setLockTimeoutSec((int) (byte) 1);
        hdfsSpout12.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test104");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout24.nextTuple();
    }

    @Test
    public void test105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test105");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test106");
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
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector38 = hdfsSpout37.getCollector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout37.nextTuple();
    }

    @Test
    public void test107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test107");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.withConfigKey("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout20.close();
    }

    @Test
    public void test108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test108");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout26.nextTuple();
    }

    @Test
    public void test109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test109");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout6.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setMaxOutstanding((int) (short) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setLockTimeoutSec((int) '4');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout19.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout19.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = hdfsSpout23.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout27 = hdfsSpout25.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout32 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout34 = hdfsSpout32.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout36 = hdfsSpout32.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout38 = hdfsSpout32.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout40 = hdfsSpout38.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout41 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout41.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout41.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout47 = hdfsSpout45.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout49 = hdfsSpout47.setClocksInSync(true);
        java.lang.String[] strArray52 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout53 = hdfsSpout47.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout38.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout55 = hdfsSpout25.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout16.withOutputFields(strArray52);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout57 = hdfsSpout0.withOutputFields(strArray52);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test110");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.close();
    }

    @Test
    public void test111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test111");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test112");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test113");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test114");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout20.close();
    }

    @Test
    public void test115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test115");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test116");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        hdfsSpout4.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout4.setMaxOutstanding((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test117");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test118");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setLockTimeoutSec((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout8.withOutputStream("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.close();
    }

    @Test
    public void test119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test119");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setClocksInSync(false);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test120");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setLockTimeoutSec(10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test121");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout2.setBadFilesDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout2.close();
    }

    @Test
    public void test122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test122");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout12.withOutputFields(strArray74);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout79.nextTuple();
    }

    @Test
    public void test123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test123");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test124");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test125");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = hdfsSpout0.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setMaxOutstanding((int) '4');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout7.nextTuple();
    }

    @Test
    public void test126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test126");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout42.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout42.close();
    }

    @Test
    public void test127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test127");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout20.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout26 = hdfsSpout20.setMaxOutstanding((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout26.close();
    }

    @Test
    public void test128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test128");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setSourceDir("hi!");
        hdfsSpout0.activate();
        hdfsSpout0.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout0.withConfigKey("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test129");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test130");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector9 = hdfsSpout8.getCollector();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test131");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector7 = hdfsSpout6.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout6.setCommitFrequencyCount((int) (byte) 100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout9.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setBadFilesDir("hi!");
        org.apache.hadoop.fs.Path path14 = hdfsSpout11.getLockDirPath();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = hdfsSpout11.getComponentConfiguration();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.close();
    }

    @Test
    public void test132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test132");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout19.nextTuple();
    }

    @Test
    public void test133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test133");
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
        hdfsSpout21.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout21.nextTuple();
    }

    @Test
    public void test134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test134");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout19.nextTuple();
    }

    @Test
    public void test135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test135");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.nextTuple();
    }

    @Test
    public void test136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test136");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout73 = hdfsSpout71.setArchiveDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout73.close();
    }

    @Test
    public void test137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test137");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test138");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout45.close();
    }

    @Test
    public void test139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test139");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setClocksInSync(false);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test140");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout2.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout2.setLockTimeoutSec((int) '#');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout2.close();
    }

    @Test
    public void test141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test141");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout40.close();
    }

    @Test
    public void test142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test142");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout16.nextTuple();
    }

    @Test
    public void test143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test143");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setMaxOutstanding((int) (short) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test144");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout19.nextTuple();
    }

    @Test
    public void test145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test145");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout6.close();
    }

    @Test
    public void test146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test146");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout8.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setClocksInSync(true);
        java.lang.String[] strArray19 = new java.lang.String[] { "hi!", "" };
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout14.withOutputFields(strArray19);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout0.withOutputFields(strArray19);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout21.close();
    }

    @Test
    public void test147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test147");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test148");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setCommitFrequencySec(10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setLockTimeoutSec((int) (short) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.close();
    }

    @Test
    public void test149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test149");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test150");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test151");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setLockTimeoutSec((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        hdfsSpout8.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test152");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setLockTimeoutSec(1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test153");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test154");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        org.apache.hadoop.fs.Path path6 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.withConfigKey("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test155");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setLockTimeoutSec((int) (byte) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("");
        hdfsSpout10.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout10.setCommitFrequencySec((int) 'a');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test156");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        hdfsSpout2.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout2.close();
    }

    @Test
    public void test157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test157");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setLockDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout18.nextTuple();
    }

    @Test
    public void test158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test158");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout6.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setMaxOutstanding((int) '4');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test159");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test160");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout5.nextTuple();
    }

    @Test
    public void test161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test161");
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
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout79 = hdfsSpout12.withOutputFields(strArray74);
        hdfsSpout79.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout79.nextTuple();
    }

    @Test
    public void test162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test162");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout19.nextTuple();
    }

    @Test
    public void test163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test163");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setMaxOutstanding((int) (byte) 1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test164");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout26.close();
    }

    @Test
    public void test165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test165");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.nextTuple();
    }

    @Test
    public void test166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test166");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setReaderType("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout7.close();
    }

    @Test
    public void test167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test167");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout6.setSourceDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.nextTuple();
    }

    @Test
    public void test168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test168");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test169");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test170");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setCommitFrequencyCount(0);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setMaxOutstanding((int) 'a');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setCommitFrequencyCount((int) (short) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test171");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout15.close();
    }

    @Test
    public void test172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test172");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test173");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test174");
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
        org.apache.hadoop.fs.Path path21 = hdfsSpout8.getLockDirPath();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.close();
    }

    @Test
    public void test175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test175");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout6.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout6.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test176");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setLockDir("hi!");
        hdfsSpout7.deactivate();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setIgnoreSuffix("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout7.close();
    }

    @Test
    public void test177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test177");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setCommitFrequencyCount((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout19.setSourceDir("hi!");
        hdfsSpout6.fail((java.lang.Object) hdfsSpout21);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout21.close();
    }

    @Test
    public void test178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test178");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout8.setSourceDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout8.setCommitFrequencySec((int) (short) 100);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.nextTuple();
    }

    @Test
    public void test179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test179");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = hdfsSpout8.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout11.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout13.setLockTimeoutSec((int) ' ');
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setClocksInSync(false);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout17.close();
    }

    @Test
    public void test180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test180");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout4.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setReaderType("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test181");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.hadoop.fs.Path path8 = hdfsSpout7.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout7.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setCommitFrequencySec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.withConfigKey("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout14.close();
    }

    @Test
    public void test182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test182");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout8.nextTuple();
    }

    @Test
    public void test183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test183");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setBadFilesDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout0.setCommitFrequencyCount((int) (short) -1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout0.setCommitFrequencyCount((int) (byte) 10);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.close();
    }

    @Test
    public void test184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test184");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = hdfsSpout2.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout2.setArchiveDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout5.nextTuple();
    }

    @Test
    public void test185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test185");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test186");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout0.setCommitFrequencyCount(1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockTimeoutSec(100);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setArchiveDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout12.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout12.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout16.setSourceDir("");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout18.nextTuple();
    }

    @Test
    public void test187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test187");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout13.nextTuple();
    }

    @Test
    public void test188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test188");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test189");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setCommitFrequencySec(0);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout16.nextTuple();
    }

    @Test
    public void test190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test190");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout9 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = hdfsSpout7.setArchiveDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout13 = hdfsSpout7.setLockDir("hi!");
        hdfsSpout7.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout7.nextTuple();
    }

    @Test
    public void test191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test191");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.activate();
        hdfsSpout0.ack((java.lang.Object) "");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout5 = hdfsSpout0.setMaxOutstanding((int) '#');
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout5.nextTuple();
    }

    @Test
    public void test192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test192");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout25.close();
    }

    @Test
    public void test193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test193");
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
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout11.nextTuple();
    }

    @Test
    public void test194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test194");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withConfigKey("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setSourceDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.nextTuple();
    }

    @Test
    public void test195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test195");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setHdfsUri("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.withOutputStream("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout8.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout11 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout11.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout15 = hdfsSpout11.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout17 = hdfsSpout15.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout17.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout21 = hdfsSpout17.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout23 = hdfsSpout21.setMaxOutstanding(0);
        hdfsSpout10.ack((java.lang.Object) hdfsSpout21);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout10.close();
    }

    @Test
    public void test196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test196");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.hadoop.fs.Path path5 = hdfsSpout0.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout7 = hdfsSpout0.setClocksInSync(true);
        hdfsSpout0.activate();
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout0.nextTuple();
    }

    @Test
    public void test197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test197");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout0.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setClocksInSync(true);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = hdfsSpout10.setLockTimeoutSec((int) (short) 10);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout16 = hdfsSpout14.setSourceDir("hi!");
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = hdfsSpout16.getComponentConfiguration();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout19 = hdfsSpout16.setCommitFrequencyCount((int) ' ');
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector20 = hdfsSpout16.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout16.setBadFilesDir("hi!");
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout22.nextTuple();
    }

    @Test
    public void test198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test198");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = new org.apache.storm.hdfs.spout.HdfsSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout2.setHdfsUri("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout2.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout6.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout10 = hdfsSpout6.setMaxOutstanding((int) (short) 1);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout12 = hdfsSpout10.setIgnoreSuffix("");
        org.apache.hadoop.fs.Path path13 = hdfsSpout12.getLockDirPath();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout14 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout14.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout18 = hdfsSpout14.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout20 = hdfsSpout18.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout22 = hdfsSpout20.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout24 = hdfsSpout22.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout25 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout25.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout29 = hdfsSpout25.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout31 = hdfsSpout25.setIgnoreSuffix("hi!");
        hdfsSpout22.fail((java.lang.Object) hdfsSpout25);
        hdfsSpout25.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext35 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector36 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout25.open(strMap34, topologyContext35, spoutOutputCollector36);
        org.apache.storm.task.TopologyContext topologyContext38 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout39 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout39.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout43 = hdfsSpout39.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout45 = hdfsSpout43.setHdfsUri("");
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector46 = hdfsSpout45.getCollector();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout48 = hdfsSpout45.setLockTimeoutSec((int) '4');
        java.util.Map<java.lang.String, java.lang.Object> strMap49 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout50 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout50.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout54 = hdfsSpout50.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout56 = hdfsSpout54.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout58 = hdfsSpout56.setLockDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout60 = hdfsSpout58.setBadFilesDir("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout61 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        hdfsSpout61.fail((java.lang.Object) 10.0f);
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout65 = hdfsSpout61.withConfigKey("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout67 = hdfsSpout61.setIgnoreSuffix("hi!");
        hdfsSpout58.fail((java.lang.Object) hdfsSpout61);
        hdfsSpout61.deactivate();
        java.util.Map<java.lang.String, java.lang.Object> strMap70 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.emptyConf();
        org.apache.storm.task.TopologyContext topologyContext71 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.context();
        org.apache.storm.spout.SpoutOutputCollector spoutOutputCollector72 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.collector();
        hdfsSpout61.open(strMap70, topologyContext71, spoutOutputCollector72);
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
        hdfsSpout45.open(strMap49, topologyContext71, spoutOutputCollector96);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout12.open(strMap34, topologyContext38, spoutOutputCollector96);
    }

    @Test
    public void test199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "HdfsSpoutRandoopErrorRaw0.test199");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout0 = org.apache.storm.hdfs.spout.randoop.HdfsSpoutRandoopSeeds.configuredSpout();
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout2 = hdfsSpout0.setReaderType("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout4 = hdfsSpout0.setLockDir("hi!");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout6 = hdfsSpout4.setIgnoreSuffix("");
        org.apache.storm.hdfs.spout.HdfsSpout hdfsSpout8 = hdfsSpout4.setCommitFrequencySec((int) (short) -1);
        // during test generation this statement threw an exception of type java.lang.NullPointerException in error
        hdfsSpout4.nextTuple();
    }
}

