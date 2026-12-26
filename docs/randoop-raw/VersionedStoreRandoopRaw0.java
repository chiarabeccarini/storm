package org.apache.storm.utils.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class VersionedStoreRandoopRaw0 {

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
    public void test0001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0001");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message: hi! is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0002");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "1) test0002(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0003");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0004");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0005");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0006");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "2) test0006(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0007");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0008");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "3) test0008(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0009");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0010");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message: hi! is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0011");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
    }

    @Test
    public void test0012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0012");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test0012(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0013");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0014");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009271");
// flaky "5) test0014(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0015");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
// flaky "6) test0015(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0016");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0017");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "7) test0017(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "1) test0017(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "1) test0017(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0018");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "8) test0018(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "2) test0018(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0019");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "9) test0019(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290011600" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290011600");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0020");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(longList3);
// flaky "10) test0020(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0021");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message: hi! is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "11) test0021(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0022");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        versionedStore2.cleanup((-1));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0023");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0024");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "12) test0024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "3) test0024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290012219" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290012219");
    }

    @Test
    public void test0025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0025");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "13) test0025(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0026");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "14) test0026(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0027");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
// flaky "15) test0027(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290012724");
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0028");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.versionPath((long) ' ');
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/32" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/32");
    }

    @Test
    public void test0029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0029");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
// flaky "16) test0029(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012923" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012923");
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0030");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0031");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0032");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass8 = longList7.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "17) test0032(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0033");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "18) test0033(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0034");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test0034(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "4) test0034(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
    }

    @Test
    public void test0035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0035");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        versionedStore2.deleteVersion((long) '#');
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "20) test0035(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "5) test0035(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0036");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass7 = longList6.getClass();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0037");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "21) test0037(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0038");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "22) test0038(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0039");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012923");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0040");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str9 = versionedStore2.versionPath(1L);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009401");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
// flaky "23) test0040(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0041");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) ' ');
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0042");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "24) test0042(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0043");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0044");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
    }

    @Test
    public void test0045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0045");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290010943");
// flaky "25) test0045(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0046");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.createVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009401");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
// flaky "26) test0046(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798290015409" + "'", str3, "/1798290015409");
    }

    @Test
    public void test0047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0047");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "27) test0047(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.Class<?> wildcardClass19 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "6) test0047(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "2) test0047(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0048");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "28) test0048(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0049");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0050");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0051");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertNotNull(longList3);
// flaky "29) test0051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0052");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0053");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
// flaky "30) test0053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(longList3);
// flaky "7) test0053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "3) test0053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "1) test0053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290016447" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290016447");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
    }

    @Test
    public void test0054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0054");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0055");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "31) test0055(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290016946" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0056");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) 1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0057");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0058");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290012017", true);
    }

    @Test
    public void test0059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0059");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass7 = longList6.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0060");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0061");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "32) test0061(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "8) test0061(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "4) test0061(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290017337" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290017337");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0062");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        versionedStore2.cleanup((int) (short) -1);
    }

    @Test
    public void test0063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0063");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0064");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) ' ');
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test0065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0065");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) 0);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "33) test0065(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0066");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290014543", true);
    }

    @Test
    public void test0067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0067");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "34) test0067(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0068");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0069");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "35) test0069(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "9) test0069(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0070");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290012618");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0071");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012822");
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0072");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
// flaky "36) test0072(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290018458" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290018458");
    }

    @Test
    public void test0073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0073");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) '4');
        org.junit.Assert.assertNotNull(longList3);
// flaky "37) test0073(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
    }

    @Test
    public void test0074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0074");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "38) test0074(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0075");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath(10L);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0076");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (short) -1);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290018786");
// flaky "39) test0076(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0077");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
// flaky "40) test0077(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290019075" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290019075");
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test0078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0078");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0079");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "41) test0079(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0080");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "42) test0080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0081");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0082");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "43) test0082(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "10) test0082(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0083");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "44) test0083(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0084");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0085");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0086");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "45) test0086(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290019626" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290019626");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0087");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str19 = versionedStore2.createVersion(1L);
        versionedStore2.deleteVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "46) test0087(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "11) test0087(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "5) test0087(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test0088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0088");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "47) test0088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "12) test0088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "6) test0088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "2) test0088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290019959" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290019959");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0089");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '#');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822/35" + "'", str4, "/tmp/randoop/VersionedStore/hi!/0/1798290012822/35");
    }

    @Test
    public void test0090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0090");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
// flaky "48) test0090(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore/hi!/32");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0091");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "49) test0091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
// flaky "13) test0091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290020062");
    }

    @Test
    public void test0092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0092");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        java.lang.Long long8 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0093");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/52", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0094");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0095");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0096");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/52");
// flaky "50) test0096(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0097");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        versionedStore2.deleteVersion((-1L));
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0098");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290018945", true);
    }

    @Test
    public void test0099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0099");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.deleteVersion((long) (short) 0);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
    }

    @Test
    public void test0100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0100");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290018458");
        org.junit.Assert.assertNull(long4);
// flaky "51) test0100(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290020856" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290020856");
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0101");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "52) test0101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "14) test0101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "7) test0101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020878" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290020878");
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0102");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
// flaky "53) test0102(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/32");
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "15) test0102(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0103");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "54) test0103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0104");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290011147");
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0105");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290016623", true);
    }

    @Test
    public void test0106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0106");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.failVersion("/1798290016574");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "55) test0106(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290022031" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290022031");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/100");
    }

    @Test
    public void test0107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0107");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016772");
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.String str18 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str19 = versionedStore2.mostRecentVersionPath();
        java.lang.String str20 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "56) test0107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long16);
// flaky "16) test0107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str18, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str19);
// flaky "8) test0107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290022202" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290022202");
    }

    @Test
    public void test0108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0108");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "57) test0108(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290022223" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290022223");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0109");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) -1);
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "58) test0109(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0110");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "59) test0110(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "17) test0110(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "9) test0110(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290022575" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290022575");
    }

    @Test
    public void test0111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0111");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290021466", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0112");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.versionPath((long) '4');
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "60) test0112(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290022743" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290022743");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/52");
    }

    @Test
    public void test0113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0113");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290014345", true);
    }

    @Test
    public void test0114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0114");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "61) test0114(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long14);
// flaky "18) test0114(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290023052" + "'", str15, "/tmp/randoop/VersionedStore/hi!/1798290023052");
    }

    @Test
    public void test0115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0115");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018786");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290020286");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "62) test0115(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290023076" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290023076");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0116");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "63) test0116(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0117");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        versionedStore2.deleteVersion((long) (-1));
        java.lang.String str6 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100/100");
    }

    @Test
    public void test0118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0118");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0119");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290022097");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0120");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass16 = longList15.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test0120(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0121");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0122");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) 0);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "65) test0122(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0123");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0124");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "66) test0124(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "19) test0124(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "10) test0124(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0125");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "67) test0125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "20) test0125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290024504" + "'", str11, "/tmp/randoop/VersionedStore/hi!/1798290024504");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0126");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.cleanup();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290013382");
// flaky "68) test0126(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0127");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0128");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
// flaky "69) test0128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/-1");
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "21) test0128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290024748" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290024748");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0129");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "70) test0129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0130");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "71) test0130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0131");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.createVersion((long) 1);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1" + "'", str7, "/1");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0132");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018395");
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0133");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0134");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (short) 100);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test0135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0135");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "72) test0135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0136");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0137");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290016089", true);
    }

    @Test
    public void test0138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0138");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290018023", false);
    }

    @Test
    public void test0139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0139");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.String str5 = versionedStore2.versionPath((-1L));
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/-1" + "'", str5, "/-1");
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0140");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012923", true);
    }

    @Test
    public void test0141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0141");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "73) test0141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "22) test0141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "11) test0141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "3) test0141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290025536" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290025536");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0142");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290010943", false);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long3);
    }

    @Test
    public void test0143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0143");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) (byte) 10);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "74) test0143(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290025784" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290025784");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0144");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.createVersion((long) '#');
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/35" + "'", str10, "/35");
    }

    @Test
    public void test0145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0145");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/32", false);
    }

    @Test
    public void test0146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0146");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "75) test0146(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012509/1798290026097" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012509/1798290026097");
    }

    @Test
    public void test0147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0147");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0148");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str19 = versionedStore2.createVersion((long) 0);
        versionedStore2.deleteVersion((long) (byte) 10);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "76) test0148(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290026201" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290026201");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test0149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0149");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "77) test0149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList21 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "23) test0149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "12) test0149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "4) test0149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290026233" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290026233");
        org.junit.Assert.assertNotNull(longList21);
    }

    @Test
    public void test0150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0150");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019836");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0151");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0152");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0153");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012535", false);
    }

    @Test
    public void test0154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0154");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290024504");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0155");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290012219", true);
        versionedStore2.deleteVersion(0L);
    }

    @Test
    public void test0156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0156");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018395");
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0157");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290017651");
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0158");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0159");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0160");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) -1);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "78) test0160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "24) test0160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0161");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
// flaky "79) test0161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1798290027012" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/1798290027012");
    }

    @Test
    public void test0162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0162");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/32", false);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290020308");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0163");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "80) test0163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290027171" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290027171");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0164");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        java.lang.String str9 = versionedStore2.createVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290026072");
// flaky "81) test0164(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/97");
// flaky "25) test0164(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290027216" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290027216");
    }

    @Test
    public void test0165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0165");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "82) test0165(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0166");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290015101");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0167");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
// flaky "83) test0167(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        java.lang.Long long19 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList20 = versionedStore2.getAllVersions();
        java.lang.String str21 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "26) test0167(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long19);
        org.junit.Assert.assertNotNull(longList20);
        org.junit.Assert.assertEquals("'" + str21 + "' != '" + "hi!" + "'", str21, "hi!");
    }

    @Test
    public void test0168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0168");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0169");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0170");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
// flaky "84) test0170(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290012187");
        org.junit.Assert.assertNotNull(longList3);
// flaky "27) test0170(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "13) test0170(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0171");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0172");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0173");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str14 = versionedStore2.versionPath((long) 1);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "85) test0173(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "28) test0173(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test0174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0174");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "86) test0174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290027936" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290027936");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0175");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str13 = versionedStore2.createVersion();
        java.lang.String str15 = versionedStore2.versionPath((long) 100);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "87) test0175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "29) test0175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290028213" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1798290028213");
// flaky "14) test0175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test0176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0176");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "88) test0176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0177");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290023644", true);
    }

    @Test
    public void test0178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0178");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) ' ');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290028577");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0179");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.createVersion((long) 1);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1" + "'", str7, "/1");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0180");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014947");
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test0180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "30) test0180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "15) test0180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test0181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0181");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/0" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100/0");
    }

    @Test
    public void test0182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0182");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.Long long18 = versionedStore2.mostRecentVersion();
        java.lang.String str19 = versionedStore2.mostRecentVersionPath();
        java.lang.String str21 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test0182(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "31) test0182(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(long18);
        org.junit.Assert.assertNull(str19);
// flaky "16) test0182(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str21, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0183");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290025659");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
    }

    @Test
    public void test0184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0184");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.String str3 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798290012120" + "'", str3, "/1798290012120");
    }

    @Test
    public void test0185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0185");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290013021", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290013021" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290013021");
        org.junit.Assert.assertNotNull(longList4);
    }

    @Test
    public void test0186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0186");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "91) test0186(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0187");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
// flaky "92) test0187(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0188");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) '#');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019417");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "93) test0188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0189");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.versionPath((long) 0);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "94) test0189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "32) test0189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
// flaky "17) test0189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "5) test0189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290029177" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290029177");
    }

    @Test
    public void test0190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0190");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "95) test0190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0191");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
// flaky "96) test0191(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290029250" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290029250");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0192");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0193");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) -1);
        java.lang.Long long9 = versionedStore2.mostRecentVersion(100L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/-1" + "'", str7, "/-1");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0194");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0195");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
// flaky "97) test0195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009271");
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "33) test0195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0196");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
        org.junit.Assert.assertNull(str8);
// flaky "98) test0196(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/1798290029415" + "'", str9, "/1798290029415");
    }

    @Test
    public void test0197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0197");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
// flaky "99) test0197(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290029453" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290029453");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0198");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290016230", true);
    }

    @Test
    public void test0199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0199");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012509");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0200");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0201");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
// flaky "100) test0201(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        java.lang.Long long19 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList20 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "34) test0201(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long19);
        org.junit.Assert.assertNotNull(longList20);
    }

    @Test
    public void test0202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0202");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0203");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 100);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0204");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "101) test0204(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0205");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.cleanup(0);
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0206");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        versionedStore2.deleteVersion(100L);
        java.lang.String str15 = versionedStore2.createVersion();
        java.lang.String str17 = versionedStore2.versionPath((long) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
// flaky "102) test0206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290029778" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/1798290029778");
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str17, "/tmp/randoop/VersionedStore/hi!/0/100");
    }

    @Test
    public void test0207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0207");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "103) test0207(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290029833" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290029833");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0208");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0209");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "104) test0209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0210");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0211");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
// flaky "105) test0211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290030167" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290030167");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/0");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test0212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0212");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "106) test0212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str9);
// flaky "35) test0212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0213");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "107) test0213(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0214");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        versionedStore2.deleteVersion(100L);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0215");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.String str16 = versionedStore2.versionPath((long) (short) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "108) test0215(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
// flaky "36) test0215(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0216");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0217");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/52", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0218");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290027449", false);
    }

    @Test
    public void test0219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0219");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "109) test0219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "37) test0219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "18) test0219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "6) test0219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290030729" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290030729");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "1) test0219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertTrue("'" + long15 + "' != '" + (-1L) + "'", long15 == (-1L));
    }

    @Test
    public void test0220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0220");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0221");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.cleanup();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0222");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290020856");
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0223");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "110) test0223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) 0);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "38) test0223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "19) test0223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "7) test0223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031107" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290031107");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0224");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.cleanup();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0225");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "111) test0225(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "39) test0225(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "20) test0225(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "8) test0225(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031160" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290031160");
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test0226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0226");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.createVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "112) test0226(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "40) test0226(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "21) test0226(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "9) test0226(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test0227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0227");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0");
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0228");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
// flaky "113) test0228(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031284" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290031284");
// flaky "41) test0228(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "22) test0228(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0229");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0230");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str13 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008792");
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/100");
        org.junit.Assert.assertNotNull(longList3);
// flaky "114) test0230(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "42) test0230(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031337" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1798290031337");
    }

    @Test
    public void test0231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0231");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "115) test0231(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290031432" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290031432");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0232");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/97", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0233");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str14 = versionedStore2.versionPath((long) (-1));
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (short) 10);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0234");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0235");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
// flaky "116) test0235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290031759" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290031759");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNotNull(longList15);
    }

    @Test
    public void test0236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0236");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1");
        java.lang.String str10 = versionedStore2.createVersion(0L);
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "117) test0236(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
// flaky "43) test0236(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0237");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 10);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0238");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "118) test0238(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "44) test0238(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "23) test0238(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031938" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290031938");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0239");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/100");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0240");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290022812");
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0241");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019075");
        java.lang.String str23 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "119) test0241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "45) test0241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
        org.junit.Assert.assertNull(str23);
    }

    @Test
    public void test0242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0242");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290022837", false);
    }

    @Test
    public void test0243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0243");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "120) test0243(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032258" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290032258");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
// flaky "46) test0243(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0244");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290027958");
        org.junit.Assert.assertNotNull(longList3);
// flaky "121) test0244(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "47) test0244(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0245");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290030455", false);
    }

    @Test
    public void test0246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0246");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList6);
// flaky "122) test0246(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290032469" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290032469");
    }

    @Test
    public void test0247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0247");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.versionPath(0L);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "123) test0247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "48) test0247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "24) test0247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "10) test0247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032493" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290032493");
    }

    @Test
    public void test0248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0248");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str14 = versionedStore2.versionPath((long) 1);
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "124) test0248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "49) test0248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0249");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "125) test0249(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290032566" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290032566");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test0250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0250");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0251");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "126) test0251(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032751" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290032751");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0252");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) 100);
// flaky "127) test0252(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/1798290032796" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10/100/1798290032796");
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0253");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0254");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0255");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion(0L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/-1" + "'", str7, "/-1");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/0" + "'", str9, "/0");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0256");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath(10L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290028577");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0257");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290025536");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0258");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724/10", true);
        java.lang.String str4 = versionedStore2.createVersion((long) 'a');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/10/97" + "'", str4, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/10/97");
    }

    @Test
    public void test0259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0259");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass12 = longList11.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0260");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str19 = versionedStore2.versionPath((long) (short) 10);
        java.lang.String str21 = versionedStore2.versionPath((long) (byte) 1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "128) test0260(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290033072" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290033072");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str21, "/tmp/randoop/VersionedStore/hi!/0/1");
    }

    @Test
    public void test0261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0261");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "129) test0261(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "50) test0261(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "25) test0261(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test0262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0262");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.versionPath((long) ' ');
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "130) test0262(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
// flaky "51) test0262(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str15, "/tmp/randoop/VersionedStore/hi!/32");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0263");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
// flaky "131) test0263(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290026120");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "52) test0263(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0264");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((-1L));
        java.lang.String str10 = versionedStore2.createVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/-1" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290008866/-1");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
    }

    @Test
    public void test0265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0265");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        versionedStore2.cleanup(10);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.deleteVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "132) test0265(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
    }

    @Test
    public void test0266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0266");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/-1", true);
    }

    @Test
    public void test0267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0267");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013070", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/97");
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str5);
// flaky "133) test0267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290033369" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290033369");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290013070" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290013070");
    }

    @Test
    public void test0268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0268");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290020286");
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/100" + "'", str10, "/100");
// flaky "134) test0268(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/1798290033391" + "'", str13, "/1798290033391");
    }

    @Test
    public void test0269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0269");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "135) test0269(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0270");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.getRoot();
        java.lang.String str6 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10/100");
// flaky "136) test0270(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/1798290033518" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100/1798290033518");
    }

    @Test
    public void test0271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0271");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0272");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "137) test0272(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290033566" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290033566");
// flaky "53) test0272(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290033566" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290033566");
    }

    @Test
    public void test0273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0273");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.deleteVersion((long) '4');
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0274");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (byte) -1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str3, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0275");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.cleanup(100);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(100L);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0276");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "138) test0276(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290033759" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290033759");
// flaky "54) test0276(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290033759" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290033759");
    }

    @Test
    public void test0277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0277");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/97", false);
        versionedStore2.cleanup();
    }

    @Test
    public void test0278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0278");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) -1);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/-1");
    }

    @Test
    public void test0279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0279");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.versionPath(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "139) test0279(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "55) test0279(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "26) test0279(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str13, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0280");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290030415");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(longList15);
    }

    @Test
    public void test0281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0281");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) 0);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0282");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0283");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "140) test0283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290034248" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290034248");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(str16);
// flaky "56) test0283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290034248" + "'", str17, "/tmp/randoop/VersionedStore/hi!/0/1798290034248");
    }

    @Test
    public void test0284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0284");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020989", false);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290008866/1798290031552");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0285");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "141) test0285(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290034428" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290034428");
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0286");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
// flaky "142) test0286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290034507" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290034507");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0287");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup((int) (short) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290026463");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0288");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018786");
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "143) test0288(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0289");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0290");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (byte) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0291");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "144) test0291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        java.lang.String str23 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str24 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "57) test0291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "27) test0291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "11) test0291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290034661" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290034661");
        org.junit.Assert.assertNull(long21);
        org.junit.Assert.assertNull(str23);
// flaky "2) test0291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str24 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290034661" + "'", str24, "/tmp/randoop/VersionedStore/hi!/1798290034661");
    }

    @Test
    public void test0292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0292");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup((int) (byte) 0);
        versionedStore2.cleanup((int) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "145) test0292(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0293");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290015534");
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0294");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0295");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion(10L);
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0296");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.versionPath((long) (-1));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/-1");
    }

    @Test
    public void test0297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0297");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0298");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.String str15 = versionedStore2.versionPath(10L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0299");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/97");
// flaky "146) test0299(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290035055" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290035055");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/0");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0300");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290020392");
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0301");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290012219");
        java.lang.String str14 = versionedStore2.versionPath((long) '4');
        org.junit.Assert.assertNotNull(longList3);
// flaky "147) test0301(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
// flaky "58) test0301(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/52" + "'", str14, "/tmp/randoop/VersionedStore/hi!/52");
    }

    @Test
    public void test0302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0302");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008866/-1");
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "148) test0302(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test0303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0303");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion(0L);
        java.lang.String str11 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "149) test0303(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "59) test0303(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
    }

    @Test
    public void test0304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0304");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        versionedStore2.deleteVersion((long) 1);
        versionedStore2.deleteVersion((long) (byte) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0305");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (-1));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0306");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290029796");
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0307");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.createVersion((long) 'a');
        java.lang.String str5 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290025389");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/97" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/97");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866" + "'", str5, "/tmp/randoop/VersionedStore/hi!/1798290008866");
    }

    @Test
    public void test0308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0308");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) 0);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) 0);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "150) test0308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0309");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
// flaky "151) test0309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/1798290012120");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath(1L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "60) test0309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "28) test0309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0310");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
// flaky "152) test0310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/1798290035548" + "'", str5, "/1798290035548");
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0311");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017629");
        versionedStore2.cleanup((int) '4');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath(100L);
        versionedStore2.cleanup((int) (short) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "" + "'", str9, "");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test0312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0312");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.createVersion((-1L));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "153) test0312(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str11, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0313");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062", true);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str6 = versionedStore2.createVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290020062/-1");
    }

    @Test
    public void test0314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0314");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.createVersion((long) 'a');
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "154) test0314(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/97" + "'", str12, "/tmp/randoop/VersionedStore/hi!/97");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0315");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 10);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0316");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) (byte) 100);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0317");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) '#');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.Long long14 = versionedStore2.mostRecentVersion(100L);
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) 100);
// flaky "155) test0317(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290010943");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "61) test0317(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0318");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (short) 1);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0319");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass7 = longList6.getClass();
        org.junit.Assert.assertNull(long4);
// flaky "156) test0319(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290035824" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290035824");
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0320");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290026521", true);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long3);
    }

    @Test
    public void test0321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0321");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/97", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0322");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020878", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0323");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (short) 1);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "157) test0323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "62) test0323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290035964" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1798290035964");
    }

    @Test
    public void test0324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0324");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str14 = versionedStore2.versionPath((long) (-1));
        java.lang.Long long16 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0325");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.Long long18 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "158) test0325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0326");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(10L);
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "159) test0326(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "63) test0326(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290036038" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290036038");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0327");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
// flaky "160) test0327(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList20 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList21 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test0327(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNotNull(longList20);
        org.junit.Assert.assertNotNull(longList21);
    }

    @Test
    public void test0328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0328");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290008252");
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0329");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013070", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/97");
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0330");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 0);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test0331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0331");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "161) test0331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass21 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "65) test0331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "29) test0331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "12) test0331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290036267" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290036267");
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0332");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290015101");
        versionedStore2.cleanup((-1));
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0333");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "162) test0333(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0334");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290035824");
        org.junit.Assert.assertNotNull(longList3);
// flaky "163) test0334(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "66) test0334(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
// flaky "30) test0334(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290036346" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290036346");
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test0335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0335");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/97");
// flaky "164) test0335(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290036368" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290036368");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0336");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290016447", false);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "165) test0336(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290016447/1798290036469" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290016447/1798290036469");
    }

    @Test
    public void test0337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0337");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0338");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290026410");
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "166) test0338(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0339");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
// flaky "167) test0339(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290036642" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290036642");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNotNull(longList14);
    }

    @Test
    public void test0340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0340");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016772");
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.String str18 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str20 = versionedStore2.mostRecentVersionPath((long) 1);
        versionedStore2.cleanup((int) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "168) test0340(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long16);
// flaky "67) test0340(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str18, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str20);
    }

    @Test
    public void test0341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0341");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.versionPath((long) (short) -1);
        java.lang.String str11 = versionedStore2.versionPath((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str14 = versionedStore2.createVersion((long) '4');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017022");
// flaky "169) test0341(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
// flaky "68) test0341(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290036703" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290036703");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/32" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/32");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/52");
    }

    @Test
    public void test0342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0342");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290017651");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0343");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str6 = versionedStore2.createVersion((long) 10);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0344");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "170) test0344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "69) test0344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "31) test0344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290036814" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1798290036814");
    }

    @Test
    public void test0345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0345");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup((int) '#');
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0346");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.createVersion((-1L));
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/-1");
    }

    @Test
    public void test0347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0347");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0348");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008792", true);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (byte) 100);
// flaky "171) test0348(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008792/1798290036947" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290008792/1798290036947");
    }

    @Test
    public void test0349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0349");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "172) test0349(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290036984" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/1798290036984");
    }

    @Test
    public void test0350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0350");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str18 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "173) test0350(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str18 + "' != '" + "hi!" + "'", str18, "hi!");
    }

    @Test
    public void test0351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0351");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290017651");
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0352");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) ' ');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290035207");
// flaky "174) test0352(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0353");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) ' ');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0354");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 0);
        versionedStore2.deleteVersion(1L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str8);
// flaky "175) test0354(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0355");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) 0);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str3, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0356");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290031284", true);
    }

    @Test
    public void test0357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0357");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str17 = versionedStore2.versionPath((long) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/10" + "'", str15, "/10");
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/0" + "'", str17, "/0");
    }

    @Test
    public void test0358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0358");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017136");
        java.lang.String str16 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "176) test0358(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long12);
// flaky "70) test0358(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0359");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
// flaky "177) test0359(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/-1");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "71) test0359(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290037424" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290037424");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0360");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        versionedStore2.cleanup(10);
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "178) test0360(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0361");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 10);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012509/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290012509/10");
    }

    @Test
    public void test0362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0362");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "179) test0362(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "72) test0362(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
// flaky "32) test0362(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290037605" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290037605");
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0363");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        versionedStore2.deleteVersion((long) ' ');
    }

    @Test
    public void test0364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0364");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
    }

    @Test
    public void test0365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0365");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.versionPath((long) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "180) test0365(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290037660" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290037660");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/100");
    }

    @Test
    public void test0366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0366");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.cleanup((int) 'a');
// flaky "181) test0366(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290037723" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290037723");
// flaky "73) test0366(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "33) test0366(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290037723" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290037723");
    }

    @Test
    public void test0367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0367");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 1);
        versionedStore2.cleanup();
        java.lang.String str16 = versionedStore2.createVersion();
        java.lang.String str18 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1");
// flaky "182) test0367(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290037743" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/1798290037743");
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test0368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0368");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0369");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/52", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
// flaky "183) test0369(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52/1798290037839" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/52/1798290037839");
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0370");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014947");
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0371");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/52", false);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017022");
// flaky "184) test0371(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52/1798290037897" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/52/1798290037897");
    }

    @Test
    public void test0372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0372");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008792/1798290014727");
        versionedStore2.cleanup(10);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "185) test0372(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0373");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0374");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008866");
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "186) test0374(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0375");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290022138");
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0376");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "187) test0376(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0377");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str19 = versionedStore2.createVersion(10L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "188) test0377(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290038017" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290038017");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test0378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0378");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018395");
        versionedStore2.deleteVersion(0L);
        versionedStore2.cleanup((int) 'a');
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0379");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "189) test0379(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0380");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.createVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014041");
        org.junit.Assert.assertNotNull(longList3);
// flaky "190) test0380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "74) test0380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "34) test0380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290038096" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290038096");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "13) test0380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test0381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0381");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "191) test0381(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0382");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/10/97");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0383");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
// flaky "192) test0383(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798290038154" + "'", str7, "/1798290038154");
    }

    @Test
    public void test0384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0384");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.cleanup((int) (short) 100);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "193) test0384(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290038173" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290038173");
    }

    @Test
    public void test0385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0385");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290037352", false);
    }

    @Test
    public void test0386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0386");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290016574", true);
    }

    @Test
    public void test0387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0387");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 10);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290021546");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/10" + "'", str15, "/10");
    }

    @Test
    public void test0388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0388");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) -1);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290008866/52");
// flaky "194) test0388(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
// flaky "75) test0388(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290038268" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290038268");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0389() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0389");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 'a');
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/97");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0390() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0390");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290011147", false);
    }

    @Test
    public void test0391() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0391");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 1);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "195) test0391(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290038346" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290038346");
// flaky "76) test0391(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0392() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0392");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup(100);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "196) test0392(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0393() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0393");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "197) test0393(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long8);
// flaky "77) test0393(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290038406" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290038406");
    }

    @Test
    public void test0394() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0394");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup((int) (byte) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
    }

    @Test
    public void test0395() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0395");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0396() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0396");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0397() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0397");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290023304", true);
    }

    @Test
    public void test0398() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0398");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.createVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "198) test0398(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str11);
// flaky "78) test0398(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/97" + "'", str13, "/tmp/randoop/VersionedStore/hi!/97");
    }

    @Test
    public void test0399() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0399");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        java.lang.Long long19 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str21 = versionedStore2.createVersion(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "199) test0399(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNull(long19);
// flaky "79) test0399(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str21, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0400() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0400");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.String str6 = versionedStore2.createVersion((long) ' ');
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1798290012120" + "'", str4, "/1798290012120");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798290012120/32" + "'", str6, "/1798290012120/32");
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0401() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0401");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290015101");
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290035033");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0402");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020989", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020989" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290020989");
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0403() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0403");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
// flaky "200) test0403(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290038742" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290038742");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0404() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0404");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290032751");
        org.junit.Assert.assertNotNull(longList3);
// flaky "201) test0404(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "80) test0404(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test0405() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0405");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message: hi! is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0406() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0406");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.String str4 = versionedStore2.createVersion(100L);
        java.lang.String str5 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822/100" + "'", str4, "/tmp/randoop/VersionedStore/hi!/0/1798290012822/100");
// flaky "202) test0406(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822/1798290038799" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012822/1798290038799");
    }

    @Test
    public void test0407() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0407");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290034428", true);
    }

    @Test
    public void test0408() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0408");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
// flaky "203) test0408(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290038873" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290038873");
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0409() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0409");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290021546");
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) '#');
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0410() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0410");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
// flaky "204) test0410(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039006" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290039006");
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0411() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0411");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((int) '#');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0412() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0412");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((-1));
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "205) test0412(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test0413() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0413");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0414() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0414");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/10/100");
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long6);
// flaky "206) test0414(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039104" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290039104");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test0415() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0415");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0416() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0416");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0417() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0417");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "207) test0417(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/10/100/1798290015076");
        java.lang.String str21 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "81) test0417(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "35) test0417(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test0418() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0418");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        versionedStore2.cleanup(10);
        java.lang.String str6 = versionedStore2.createVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290012822/-1");
    }

    @Test
    public void test0419() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0419");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        org.junit.Assert.assertNull(long4);
// flaky "208) test0419(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039296" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290039296");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0420() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0420");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.deleteVersion(10L);
        java.lang.String str6 = versionedStore2.versionPath(0L);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290019710");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/0" + "'", str6, "/0");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0421() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0421");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/35", true);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290020856");
    }

    @Test
    public void test0422() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0422");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008866/-1");
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "209) test0422(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0423() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0423");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "210) test0423(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039427" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290039427");
// flaky "82) test0423(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039427" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/1798290039427");
    }

    @Test
    public void test0424() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0424");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.versionPath((long) 100);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/100");
    }

    @Test
    public void test0425() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0425");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(10L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "211) test0425(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0426() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0426");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290038154", false);
    }

    @Test
    public void test0427() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0427");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "212) test0427(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1798290039620" + "'", str4, "/tmp/randoop/VersionedStore/hi!/10/1798290039620");
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0428() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0428");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0429() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0429");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        versionedStore2.cleanup(0);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0430() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0430");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        java.lang.String str14 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "213) test0430(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test0431() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0431");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
// flaky "214) test0431(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290039751" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290039751");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0432() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0432");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
// flaky "215) test0432(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290039788" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290039788");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0433() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0433");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.deleteVersion((long) 10);
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "216) test0433(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0434() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0434");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290012219");
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290022931");
    }

    @Test
    public void test0435() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0435");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0436() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0436");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0437() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0437");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017607");
        versionedStore2.cleanup((int) (short) -1);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0438() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0438");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290021466", false);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long3);
        org.junit.Assert.assertNotNull(longList4);
    }

    @Test
    public void test0439() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0439");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) -1);
// flaky "217) test0439(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290013070");
        org.junit.Assert.assertNotNull(longList3);
// flaky "83) test0439(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
    }

    @Test
    public void test0440() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0440");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290013070");
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str11);
// flaky "218) test0440(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290040141" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1798290040141");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0441() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0441");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) 1);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "219) test0441(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0442() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0442");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        versionedStore2.cleanup(0);
        java.lang.String str10 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test0443() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0443");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.deleteVersion((long) 100);
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0444() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0444");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0445() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0445");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290028797", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion(100L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290028797" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290028797");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0446() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0446");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290012219");
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1/100");
    }

    @Test
    public void test0447() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0447");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
// flaky "220) test0447(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0448() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0448");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (short) 1);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "221) test0448(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0449() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0449");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "222) test0449(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.String str21 = versionedStore2.mostRecentVersionPath();
        java.lang.String str22 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "84) test0449(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "36) test0449(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "14) test0449(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290040395" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290040395");
        org.junit.Assert.assertNull(str21);
        org.junit.Assert.assertNull(str22);
    }

    @Test
    public void test0450() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0450");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0451() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0451");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
// flaky "223) test0451(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/1798290012120");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "85) test0451(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "37) test0451(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test0452() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0452");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0453() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0453");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.String str6 = versionedStore2.createVersion((long) ' ');
        java.lang.String str7 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1798290012120" + "'", str4, "/1798290012120");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798290012120/32" + "'", str6, "/1798290012120/32");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798290012120" + "'", str7, "/1798290012120");
    }

    @Test
    public void test0454() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0454");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        versionedStore2.deleteVersion(100L);
        java.lang.String str15 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
// flaky "224) test0454(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290040568" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/1798290040568");
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test0455() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0455");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.versionPath((long) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "225) test0455(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "86) test0455(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test0456() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0456");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/0");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "226) test0456(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0457() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0457");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test0458() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0458");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290035207");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test0459() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0459");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str15 = versionedStore2.versionPath((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "227) test0459(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
// flaky "87) test0459(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str15, "/tmp/randoop/VersionedStore/hi!/32");
    }

    @Test
    public void test0460() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0460");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "228) test0460(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0461() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0461");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290022031");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0462() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0462");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290030555");
        org.junit.Assert.assertNotNull(longList3);
// flaky "229) test0462(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "88) test0462(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test0463() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0463");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
// flaky "230) test0463(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/0");
        java.lang.String str21 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test0463(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "38) test0463(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
        org.junit.Assert.assertEquals("'" + str21 + "' != '" + "hi!" + "'", str21, "hi!");
    }

    @Test
    public void test0464() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0464");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0465() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0465");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((-1L));
        java.lang.String str12 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "231) test0465(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test0466() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0466");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290028315");
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "232) test0466(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0467() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0467");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0468() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0468");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017851");
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0469() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0469");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.versionPath((long) (byte) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "" + "'", str8, "");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/1" + "'", str10, "/1");
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0470() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0470");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290023162", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test0471() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0471");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.succeedVersion("/0");
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
// flaky "233) test0471(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1798290041170" + "'", str12, "/tmp/randoop/VersionedStore/hi!/10/1798290041170");
    }

    @Test
    public void test0472() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0472");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.versionPath((long) '#');
        java.lang.String str11 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/35" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10/35");
// flaky "234) test0472(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1798290041190" + "'", str11, "/tmp/randoop/VersionedStore/hi!/10/1798290041190");
    }

    @Test
    public void test0473() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0473");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290036910", false);
    }

    @Test
    public void test0474() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0474");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290029268");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test0475() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0475");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 100);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
// flaky "235) test0475(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/1798290033391");
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test0475(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 0L + "'", long4 == 0L);
// flaky "39) test0475(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str9, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0476() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0476");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290023162", true);
        versionedStore2.deleteVersion((long) (short) -1);
    }

    @Test
    public void test0477() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0477");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "236) test0477(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0478() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0478");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "237) test0478(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "91) test0478(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "40) test0478(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "15) test0478(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041314" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290041314");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0479() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0479");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
// flaky "238) test0479(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/-1");
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "92) test0479(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041420" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290041420");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test0480() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0480");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290011600");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "239) test0480(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0481() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0481");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290027148");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0482() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0482");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 1);
        versionedStore2.cleanup();
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        java.lang.Long long19 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertNotNull(longList18);
        org.junit.Assert.assertNull(long19);
    }

    @Test
    public void test0483() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0483");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        java.lang.String str23 = versionedStore2.createVersion(0L);
        java.lang.Class<?> wildcardClass24 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "240) test0483(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "93) test0483(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
// flaky "41) test0483(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041614" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290041614");
        org.junit.Assert.assertNull(long21);
// flaky "16) test0483(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str23, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test0484() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0484");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290033072", true);
    }

    @Test
    public void test0485() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0485");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
// flaky "241) test0485(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/-1");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290018945");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "94) test0485(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041681" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290041681");
    }

    @Test
    public void test0486() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0486");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009857");
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0487() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0487");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "242) test0487(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290041789" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290041789");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList16);
// flaky "95) test0487(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290041789" + "'", str17, "/tmp/randoop/VersionedStore/hi!/0/1798290041789");
    }

    @Test
    public void test0488() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0488");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "243) test0488(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0489() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0489");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0490() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0490");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        java.lang.Long long18 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "244) test0490(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "96) test0490(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "42) test0490(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041855" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290041855");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0491() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0491");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        java.lang.String str18 = versionedStore2.createVersion();
// flaky "245) test0491(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290040901");
        org.junit.Assert.assertNotNull(longList3);
// flaky "97) test0491(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long17);
// flaky "43) test0491(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041897" + "'", str18, "/tmp/randoop/VersionedStore/hi!/1798290041897");
    }

    @Test
    public void test0492() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0492");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((-1L));
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0493() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0493");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str17 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "246) test0493(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "98) test0493(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "44) test0493(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290041958" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290041958");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "hi!" + "'", str17, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0494() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0494");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290020308", true);
    }

    @Test
    public void test0495() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0495");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020878", false);
        versionedStore2.deleteVersion((long) (byte) 100);
    }

    @Test
    public void test0496() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0496");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "247) test0496(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "99) test0496(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test0497() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0497");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.deleteVersion(10L);
        java.lang.String str6 = versionedStore2.versionPath(0L);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (-1));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/0" + "'", str6, "/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0498() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0498");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "248) test0498(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "100) test0498(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "45) test0498(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290042061" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290042061");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0499() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0499");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNull(long4);
// flaky "249) test0499(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw0)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290042140" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290042140");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0500() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0500");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290020183");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
    }
}
