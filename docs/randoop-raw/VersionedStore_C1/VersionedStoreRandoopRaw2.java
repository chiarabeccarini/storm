package org.apache.storm.utils.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class VersionedStoreRandoopRaw2 {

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
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1001");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "" + "'", str8, "");
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1002");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1003");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.failVersion("/-1");
        versionedStore2.failVersion("/1798570917279");
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1004");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896379", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1005");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570917556", true);
    }

    @Test
    public void test1006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1006");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str9 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1007");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test1008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1008");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
// flaky "1) test1008(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894071");
// flaky "1) test1008(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        org.junit.Assert.assertNotNull(longList3);
// flaky "1) test1008(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 1798570896608L + "'", long4 == 1798570896608L);
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1009");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570895030", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1010");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/0", false);
        java.lang.String str4 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((int) (byte) 1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0/0/0");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1011");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) -1);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/-1" + "'", str7, "/-1");
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1012");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "2) test1012(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "2) test1012(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "2) test1012(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927630" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927630");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1013");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570907014", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1014");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "3) test1014(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927667" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927667");
        org.junit.Assert.assertNull(str11);
// flaky "3) test1014(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927667" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927667");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1015");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "4) test1015(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test1015(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1016");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.cleanup(0);
        versionedStore2.deleteVersion(1798570883137L);
        java.lang.String str11 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "" + "'", str11, "");
    }

    @Test
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1017");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "5) test1017(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1018");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        java.lang.String str10 = versionedStore2.versionPath((long) 1);
        java.lang.String str12 = versionedStore2.createVersion((long) (short) 1);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 100);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "6) test1018(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570927737" + "'", str6, "/1798570927737");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/1" + "'", str10, "/1");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/1" + "'", str12, "/1");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1019");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.versionPath((-1L));
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "7) test1019(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNotNull(longList9);
// flaky "5) test1019(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test1020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1020");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.String str11 = versionedStore2.versionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str14 = versionedStore2.versionPath((long) 'a');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570909994");
// flaky "8) test1020(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0/97");
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1021");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1022");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) '4');
        versionedStore2.cleanup((int) (short) 1);
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(longList14);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1023");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "9) test1023(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "6) test1023(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "3) test1023(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927862" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927862");
        org.junit.Assert.assertNotNull(longList9);
// flaky "1) test1023(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1024");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str9 = versionedStore2.versionPath(1L);
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
// flaky "10) test1024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str12);
// flaky "7) test1024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927879" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570927879");
    }

    @Test
    public void test1025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1025");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.cleanup(10);
        java.lang.String str17 = versionedStore2.versionPath(0L);
        java.lang.Long long19 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "11) test1025(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927896" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570927896");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNull(long19);
    }

    @Test
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1026");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/100");
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '4');
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str18 = versionedStore2.mostRecentVersionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "12) test1026(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1027");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "13) test1027(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "8) test1027(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927931" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927931");
// flaky "4) test1027(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1028");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/0", true);
    }

    @Test
    public void test1029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1029");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(10);
        versionedStore2.cleanup((-1));
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1030");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        versionedStore2.deleteVersion(10L);
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "" + "'", str10, "");
    }

    @Test
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1031");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012", false);
        versionedStore2.cleanup((int) 'a');
    }

    @Test
    public void test1032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1032");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570889217", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1033");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test1034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1034");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570903556", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570903556" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570903556");
        org.junit.Assert.assertNotNull(longList4);
    }

    @Test
    public void test1035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1035");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1036");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
// flaky "14) test1036(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798570915399");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "9) test1036(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "5) test1036(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test1037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1037");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long13 = versionedStore2.mostRecentVersion(100L);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1038");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "15) test1038(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1039");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion(100L);
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "16) test1039(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928152" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928152");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
// flaky "10) test1039(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928152" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928152");
    }

    @Test
    public void test1040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1040");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896836", true);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570903617");
        versionedStore2.cleanup();
    }

    @Test
    public void test1041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1041");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884803");
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long8);
// flaky "17) test1041(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928190" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928190");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1042");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
// flaky "18) test1042(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928208" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928208");
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1043");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test1043(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1044");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.Long long6 = versionedStore2.mostRecentVersion(1798570894071L);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test1045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1045");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570906533", true);
        java.lang.String str4 = versionedStore2.createVersion(52L);
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/52");
// flaky "20) test1045(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/1798570928295" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/1798570928295");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570906533" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570906533");
    }

    @Test
    public void test1046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1046");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1047");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884168");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1048");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.createVersion((long) (byte) -1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test1049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1049");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/100");
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '4');
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "21) test1049(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test1050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1050");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath(52L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "22) test1050(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
// flaky "11) test1050(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928435" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1798570928435");
// flaky "6) test1050(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/52");
    }

    @Test
    public void test1051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1051");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (short) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570897886");
        versionedStore2.deleteVersion((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "23) test1051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "12) test1051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "7) test1051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928453" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570928453");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "2) test1051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "1) test1051(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928453" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570928453");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1052");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(10L);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "24) test1052(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1053");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "25) test1053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "13) test1053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928489" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570928489");
// flaky "8) test1053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test1054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1054");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570894211");
        java.lang.Long long17 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str18 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass19 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "26) test1054(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long17);
// flaky "14) test1054(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928507" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/1798570928507");
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1055");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 'a');
        versionedStore2.deleteVersion(10L);
        versionedStore2.cleanup(10);
        java.lang.String str16 = versionedStore2.getRoot();
        java.lang.String str18 = versionedStore2.versionPath((long) (short) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "27) test1055(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "15) test1055(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
// flaky "9) test1055(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test1056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1056");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "28) test1056(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "16) test1056(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928542" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570928542");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1057");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/-1", false);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.cleanup();
// flaky "29) test1057(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/-1/1798570928562" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/-1/1798570928562");
    }

    @Test
    public void test1058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1058");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884908", true);
        versionedStore2.cleanup((int) '#');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1059");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str15 = versionedStore2.versionPath((long) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/10/1798570917332");
        org.junit.Assert.assertNotNull(longList3);
// flaky "30) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "17) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "10) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928614" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570928614");
        org.junit.Assert.assertNull(long10);
// flaky "3) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test1060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1060");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "31) test1060(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "18) test1060(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928632" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570928632");
// flaky "11) test1060(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1061");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        org.junit.Assert.assertNotNull(longList3);
// flaky "32) test1061(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "19) test1061(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928650" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570928650");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1062");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884960");
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
    }

    @Test
    public void test1063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1063");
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
// flaky "33) test1063(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str18 = versionedStore2.getRoot();
        versionedStore2.deleteVersion(0L);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "20) test1063(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "12) test1063(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str18 + "' != '" + "hi!" + "'", str18, "hi!");
    }

    @Test
    public void test1064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1064");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.String str18 = versionedStore2.versionPath((long) ' ');
        java.lang.String str19 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
// flaky "34) test1064(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long16);
// flaky "21) test1064(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str19);
    }

    @Test
    public void test1065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1065");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "35) test1065(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
// flaky "22) test1065(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928722" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1798570928722");
    }

    @Test
    public void test1066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1066");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNull(long4);
// flaky "36) test1066(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928743" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928743");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1067");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880822", false);
        versionedStore2.cleanup();
    }

    @Test
    public void test1068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1068");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(0L);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
// flaky "37) test1068(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570914438");
        org.junit.Assert.assertNotNull(longList3);
// flaky "23) test1068(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1069");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion(0L);
        versionedStore2.cleanup((int) (byte) 100);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "38) test1069(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928796" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570928796");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test1070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1070");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570894266", true);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570917156");
    }

    @Test
    public void test1071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1071");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "39) test1071(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test1072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1072");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "40) test1072(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "24) test1072(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928868" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1798570928868");
    }

    @Test
    public void test1073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1073");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1074");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "41) test1074(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1075");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.versionPath(0L);
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (short) 0);
// flaky "42) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570928924" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570928924");
// flaky "25) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "13) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "4) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1076");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1077");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570899354");
// flaky "43) test1077(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1078");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.String str6 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/100" + "'", str6, "/100");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1079");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long6 = versionedStore2.mostRecentVersion(1L);
        java.lang.String str7 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
    }

    @Test
    public void test1080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1080");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath(1798570896608L);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "44) test1080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "26) test1080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570896608" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570896608");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1081");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1082");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNull(long11);
// flaky "45) test1082(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929115" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929115");
    }

    @Test
    public void test1083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1083");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1084");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.deleteVersion(100L);
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570912946");
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1085");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test1086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1086");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 'a');
        versionedStore2.cleanup((int) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "46) test1086(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "27) test1086(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/97");
    }

    @Test
    public void test1087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1087");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "47) test1087(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1088");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.createVersion((long) 100);
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "48) test1088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "28) test1088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929238" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570929238");
// flaky "14) test1088(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1089");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long5);
// flaky "49) test1089(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570929256" + "'", str6, "/1798570929256");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/100" + "'", str8, "/100");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1090");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        versionedStore2.deleteVersion(0L);
// flaky "50) test1090(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929288" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570929288");
// flaky "29) test1090(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "15) test1090(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test1091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1091");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        versionedStore2.deleteVersion((long) (-1));
// flaky "51) test1091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1092");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str10 = versionedStore2.versionPath((long) ' ');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str13 = versionedStore2.getRoot();
// flaky "52) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570887710");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(str8);
// flaky "30) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test1093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1093");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/-1");
        java.lang.String str10 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion(1798570896608L);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "53) test1093(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929345" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929345");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1094");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.Long long18 = versionedStore2.mostRecentVersion(1798570896608L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "54) test1094(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "31) test1094(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test1095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1095");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion(1L);
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) 1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "55) test1095(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929382" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929382");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1096");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        java.lang.String str9 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 0);
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 0);
// flaky "56) test1096(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880444");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "32) test1096(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "16) test1096(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1097");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "57) test1097(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "33) test1097(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929438" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570929438");
    }

    @Test
    public void test1098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1098");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 1);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath(100L);
// flaky "58) test1098(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/0/0");
        java.lang.String str20 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "34) test1098(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "17) test1098(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929457" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570929457");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(str20);
    }

    @Test
    public void test1099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1099");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570921741", false);
    }

    @Test
    public void test1100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1100");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "59) test1100(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929535" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929535");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "35) test1100(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929535" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929535");
    }

    @Test
    public void test1101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1101");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.versionPath((long) 0);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "60) test1101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "36) test1101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "18) test1101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929554" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570929554");
        org.junit.Assert.assertNull(long10);
// flaky "5) test1101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1102");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570902664", true);
    }

    @Test
    public void test1103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1103");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "61) test1103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "37) test1103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.String str21 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test1103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
// flaky "6) test1103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929591" + "'", str21, "/tmp/randoop/VersionedStore_C1/hi!/1798570929591");
    }

    @Test
    public void test1104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1104");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str5 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570904343");
        versionedStore2.deleteVersion((long) 10);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680");
    }

    @Test
    public void test1105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1105");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570900063", true);
    }

    @Test
    public void test1106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1106");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str18 = versionedStore2.mostRecentVersionPath(10L);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570916193");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "62) test1106(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929647" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929647");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test1107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1107");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str10 = versionedStore2.createVersion((long) 0);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10/0");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1108");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test1109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1109");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570915116", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915116/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570915116/32");
    }

    @Test
    public void test1110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1110");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.cleanup(10);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "63) test1110(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570929722" + "'", str6, "/1798570929722");
        org.junit.Assert.assertNull(str10);
// flaky "38) test1110(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/1798570929722" + "'", str11, "/1798570929722");
    }

    @Test
    public void test1111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1111");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test1112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1112");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str6 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test1112(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 0L + "'", long4 == 0L);
// flaky "39) test1112(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570929759" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570929759");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "hi!" + "'", str6, "hi!");
    }

    @Test
    public void test1113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1113");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long6 = versionedStore2.mostRecentVersion(1L);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1114");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion(100L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "65) test1114(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570929796" + "'", str6, "/1798570929796");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/100" + "'", str8, "/100");
    }

    @Test
    public void test1115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1115");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570887768", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str5 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570887768" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570887768");
    }

    @Test
    public void test1116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1116");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        versionedStore2.cleanup();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570925345");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
    }

    @Test
    public void test1117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1117");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test1118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1118");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570903197", true);
        java.lang.String str3 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570908735");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798570903197" + "'", str3, "/1798570903197");
    }

    @Test
    public void test1119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1119");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(1L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "66) test1119(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929890" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570929890");
    }

    @Test
    public void test1120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1120");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "67) test1120(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570929912" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570929912");
// flaky "40) test1120(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570929912" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570929912");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1121");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570909002", false);
    }

    @Test
    public void test1122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1122");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880822", false);
        versionedStore2.deleteVersion((long) (byte) 10);
    }

    @Test
    public void test1123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1123");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570901668", false);
    }

    @Test
    public void test1124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1124");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570900261", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570897002");
        java.lang.String str5 = versionedStore2.createVersion();
// flaky "68) test1124(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/1798570930035" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/1798570930035");
    }

    @Test
    public void test1125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1125");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 0);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1126");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.versionPath(10L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/10" + "'", str7, "/10");
    }

    @Test
    public void test1127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1127");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570896421");
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/-1" + "'", str7, "/-1");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "" + "'", str8, "");
    }

    @Test
    public void test1128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1128");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.createVersion((long) 1);
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) '4');
// flaky "69) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930106" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570930106");
// flaky "41) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "20) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "7) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "2) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNotNull(longList15);
// flaky "1) test1128(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long17 + "' != '" + 0L + "'", long17 == 0L);
    }

    @Test
    public void test1129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1129");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1130");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
// flaky "70) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/10/10");
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "42) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "21) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList8);
// flaky "8) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "3) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930145" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570930145");
    }

    @Test
    public void test1131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1131");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str5 = versionedStore2.createVersion(1798570896608L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/1798570896608" + "'", str5, "/1798570896608");
    }

    @Test
    public void test1132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1132");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) 0);
// flaky "71) test1132(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798570907440");
        org.junit.Assert.assertNotNull(longList3);
// flaky "43) test1132(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 10L + "'", long4 == 10L);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test1133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1133");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "72) test1133(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930198" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930198");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test1134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1134");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/52", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test1135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1135");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(0L);
        versionedStore2.deleteVersion((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "73) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "44) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "22) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
// flaky "9) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/52");
// flaky "4) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long15 + "' != '" + 52L + "'", long15 == 52L);
    }

    @Test
    public void test1136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1136");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(10);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/1798570905455");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1137");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.createVersion();
        versionedStore2.cleanup(100);
        java.lang.Long long21 = versionedStore2.mostRecentVersion((long) '#');
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "74) test1137(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930273" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930273");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList16);
// flaky "45) test1137(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930273" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930273");
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test1138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1138");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
// flaky "75) test1138(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930293" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930293");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1139");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.createVersion((long) 'a');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883536");
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.cleanup(0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "76) test1139(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
// flaky "46) test1139(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "23) test1139(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930316" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570930316");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1140");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570908341", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/10/1798570909253");
    }

    @Test
    public void test1141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1141");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.versionPath(1798570883137L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "77) test1141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930351" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930351");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883137" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883137");
    }

    @Test
    public void test1142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1142");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "78) test1142(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "47) test1142(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "24) test1142(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNotNull(longList15);
    }

    @Test
    public void test1143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1143");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '4');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1144");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
// flaky "79) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "48) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "25) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930404" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570930404");
    }

    @Test
    public void test1145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1145");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup(0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1146");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 10);
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "80) test1146(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "49) test1146(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930441" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570930441");
// flaky "26) test1146(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "10) test1146(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1147");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570907098", true);
    }

    @Test
    public void test1148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1148");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        versionedStore2.cleanup();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570885219");
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10/10");
    }

    @Test
    public void test1149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1149");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "81) test1149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test1150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1150");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(0);
        java.lang.String str14 = versionedStore2.createVersion((long) 'a');
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (byte) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570890134");
        java.lang.String str19 = versionedStore2.createVersion();
        java.lang.String str20 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "82) test1150(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
// flaky "50) test1150(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(long16);
// flaky "27) test1150(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930516" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1798570930516");
// flaky "11) test1150(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930516" + "'", str20, "/tmp/randoop/VersionedStore_C1/hi!/1798570930516");
    }

    @Test
    public void test1151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1151");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800");
        java.lang.String str15 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "83) test1151(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "51) test1151(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "28) test1151(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930535" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570930535");
        org.junit.Assert.assertNull(long10);
// flaky "12) test1151(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test1152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1152");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) -1);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "84) test1152(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "52) test1152(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1153");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/10");
        versionedStore2.deleteVersion((long) '#');
        java.lang.String str13 = versionedStore2.createVersion((-1L));
        java.lang.String str14 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "85) test1153(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "53) test1153(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "29) test1153(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
    }

    @Test
    public void test1154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1154");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "86) test1154(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1155");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
// flaky "87) test1155(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/1798570930611" + "'", str12, "/1798570930611");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1156");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test1157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1157");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895371");
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str15 = versionedStore2.getRoot();
        java.lang.String str17 = versionedStore2.createVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "88) test1157(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "hi!" + "'", str15, "hi!");
// flaky "54) test1157(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test1158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1158");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 1);
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test1158(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "55) test1158(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1159");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570886884", false);
    }

    @Test
    public void test1160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1160");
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
// flaky "90) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str19 = versionedStore2.createVersion((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "56) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "30) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "13) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test1161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1161");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (short) 1);
        java.lang.Long long14 = versionedStore2.mostRecentVersion(100L);
        java.lang.String str16 = versionedStore2.createVersion(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long14);
// flaky "91) test1161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883137" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
    }

    @Test
    public void test1162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1162");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "92) test1162(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.createVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570901968");
        java.lang.String str23 = versionedStore2.createVersion((long) 10);
        versionedStore2.cleanup(100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "57) test1162(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
// flaky "31) test1162(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "14) test1162(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str23, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test1163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1163");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
// flaky "93) test1163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898750");
        org.junit.Assert.assertNotNull(longList3);
// flaky "58) test1163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "32) test1163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "15) test1163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930756" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570930756");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "5) test1163(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/52");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1164");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570907440", false);
    }

    @Test
    public void test1165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1165");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570915892", false);
    }

    @Test
    public void test1166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1166");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570889387");
        versionedStore2.deleteVersion((long) 'a');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "94) test1166(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930806" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930806");
    }

    @Test
    public void test1167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1167");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "95) test1167(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
    }

    @Test
    public void test1168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1168");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.deleteVersion(1798570894071L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
    }

    @Test
    public void test1169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1169");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion(0L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/1798570913468");
// flaky "96) test1169(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "59) test1169(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930857" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570930857");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1170");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/1798570909253", false);
    }

    @Test
    public void test1171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1171");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1172");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570912750");
        org.junit.Assert.assertNotNull(longList3);
// flaky "97) test1172(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1173");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570902091", true);
        versionedStore2.deleteVersion((long) '#');
    }

    @Test
    public void test1174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1174");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
// flaky "98) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
// flaky "60) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930942" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570930942");
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1175");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "99) test1175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "61) test1175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1176");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "100) test1176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "62) test1176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.String str21 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass22 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "33) test1176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
// flaky "16) test1176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570930976" + "'", str21, "/tmp/randoop/VersionedStore_C1/hi!/1798570930976");
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1177");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570930611", false);
    }

    @Test
    public void test1178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1178");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "101) test1178(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570887710");
        org.junit.Assert.assertNotNull(longList3);
// flaky "63) test1178(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "34) test1178(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931009" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570931009");
    }

    @Test
    public void test1179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1179");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570903655", false);
    }

    @Test
    public void test1180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1180");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "102) test1180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1181");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1182");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.versionPath((long) (-1));
        java.lang.String str10 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
// flaky "103) test1182(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931077" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931077");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1183");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570902731", true);
    }

    @Test
    public void test1184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1184");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570889316", false);
    }

    @Test
    public void test1185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1185");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570889387");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570908735");
// flaky "104) test1185(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "64) test1185(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931125" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931125");
    }

    @Test
    public void test1186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1186");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(0L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570897865");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion(1798570894071L);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "105) test1186(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931141" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931141");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1187");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "106) test1187(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "65) test1187(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931157" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570931157");
    }

    @Test
    public void test1188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1188");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "107) test1188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898792");
        org.junit.Assert.assertNotNull(longList3);
// flaky "66) test1188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "35) test1188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931174" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570931174");
    }

    @Test
    public void test1189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1189");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/1798570898495", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test1190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1190");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion((-1L));
// flaky "108) test1190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570885219");
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "67) test1190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1191");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
// flaky "109) test1191(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931241" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931241");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1192");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str9 = versionedStore2.createVersion((long) (-1));
// flaky "110) test1192(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570931258" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570931258");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/100" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/100");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/-1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/-1");
    }

    @Test
    public void test1193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1193");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str16 = versionedStore2.versionPath((long) (short) 1);
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/1");
// flaky "111) test1193(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931274" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931274");
    }

    @Test
    public void test1194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1194");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.String str15 = versionedStore2.getRoot();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "112) test1194(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "hi!" + "'", str15, "hi!");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1195");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "113) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.createVersion((long) 1);
        java.lang.String str20 = versionedStore2.mostRecentVersionPath();
// flaky "68) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884363");
        java.lang.String str23 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "36) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
// flaky "17) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(str20);
// flaky "6) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931308" + "'", str23, "/tmp/randoop/VersionedStore_C1/hi!/1798570931308");
    }

    @Test
    public void test1196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1196");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "114) test1196(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570923665");
        org.junit.Assert.assertNotNull(longList3);
// flaky "69) test1196(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "37) test1196(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931325" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570931325");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test1197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1197");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str17 = versionedStore2.versionPath((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "115) test1197(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
// flaky "70) test1197(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/97");
    }

    @Test
    public void test1198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1198");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570899850");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
// flaky "116) test1198(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/1798570931359" + "'", str9, "/1798570931359");
    }

    @Test
    public void test1199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1199");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 100);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test1200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1200");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/97" + "'", str8, "/97");
    }

    @Test
    public void test1201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1201");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1202");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.versionPath((long) 100);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
    }

    @Test
    public void test1203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1203");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str6 = versionedStore2.versionPath((long) (byte) 0);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test1204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1204");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "117) test1204(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test1205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1205");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) '4');
        org.junit.Assert.assertNotNull(longList3);
// flaky "118) test1205(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
    }

    @Test
    public void test1206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1206");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898255");
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "119) test1206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "71) test1206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931496" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570931496");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1207");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "120) test1207(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1208");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898255");
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.String str15 = versionedStore2.createVersion();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "121) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "72) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931530" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570931530");
// flaky "38) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931530" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570931530");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1209");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        java.lang.String str16 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str19 = versionedStore2.mostRecentVersionPath();
        java.lang.String str21 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "122) test1209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "73) test1209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "39) test1209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(longList15);
// flaky "18) test1209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931548" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1798570931548");
        org.junit.Assert.assertNull(str19);
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test1210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1210");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.versionPath(100L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1211");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "123) test1211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.String str21 = versionedStore2.createVersion(1798570894071L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "74) test1211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str19);
// flaky "40) test1211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570894071" + "'", str21, "/tmp/randoop/VersionedStore_C1/hi!/1798570894071");
    }

    @Test
    public void test1212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1212");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath((long) 'a');
        java.lang.String str17 = versionedStore2.createVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "124) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "75) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "41) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931605" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570931605");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "19) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "7) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNotNull(longList18);
    }

    @Test
    public void test1213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1213");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891683");
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "125) test1213(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570931624" + "'", str6, "/1798570931624");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/100" + "'", str13, "/100");
    }

    @Test
    public void test1214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1214");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "126) test1214(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "76) test1214(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931642" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570931642");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1215");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
// flaky "127) test1215(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931678" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931678");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1216");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
// flaky "128) test1216(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798570897289");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.getRoot();
        versionedStore2.deleteVersion(1798570896608L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "77) test1216(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "42) test1216(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
    }

    @Test
    public void test1217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1217");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880444", false);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "129) test1217(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880444/1798570931729" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570880444/1798570931729");
    }

    @Test
    public void test1218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1218");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) -1);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
// flaky "130) test1218(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/1798570931746" + "'", str11, "/1798570931746");
        org.junit.Assert.assertNull(long13);
// flaky "78) test1218(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/1798570931746" + "'", str14, "/1798570931746");
    }

    @Test
    public void test1219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1219");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((-1));
        java.lang.String str9 = versionedStore2.mostRecentVersionPath(1L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1220");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/-1/1798570928419");
        org.junit.Assert.assertNotNull(longList3);
// flaky "131) test1220(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "79) test1220(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test1221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1221");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (short) -1);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1222");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath((long) 'a');
        versionedStore2.failVersion("/1798570889217");
        java.lang.String str19 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str21 = versionedStore2.mostRecentVersionPath((long) (short) 10);
// flaky "132) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570914264");
        org.junit.Assert.assertNotNull(longList3);
// flaky "80) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "43) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "20) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570931818" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570931818");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "8) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "2) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test1223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1223");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680");
// flaky "133) test1223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long4);
// flaky "81) test1223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931836" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931836");
    }

    @Test
    public void test1224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1224");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) '4');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570907395");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "134) test1224(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570931852" + "'", str6, "/1798570931852");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1225");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) -1);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
// flaky "135) test1225(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/1798570931870" + "'", str11, "/1798570931870");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1226");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.versionPath((-1L));
        versionedStore2.deleteVersion((long) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "136) test1226(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test1227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1227");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str5 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/100" + "'", str5, "/100");
    }

    @Test
    public void test1228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1228");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion(0L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "137) test1228(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
// flaky "82) test1228(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1229");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion(100L);
        java.lang.String str13 = versionedStore2.versionPath((long) '4');
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "138) test1229(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931936" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570931936");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/52" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/52");
    }

    @Test
    public void test1230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1230");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 10);
// flaky "139) test1230(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str6);
// flaky "83) test1230(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test1231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1231");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/1798570898495", true);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570898495/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570898495/32");
    }

    @Test
    public void test1232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1232");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.failVersion("/1798570894040");
        java.lang.String str11 = versionedStore2.createVersion((long) '4');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/52" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/52");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1233");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "140) test1233(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1234");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        versionedStore2.cleanup((-1));
// flaky "141) test1234(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570896608");
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1235");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570926346", false);
    }

    @Test
    public void test1236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1236");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570920287");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1237");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570900261", false);
        versionedStore2.cleanup((int) ' ');
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test1238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1238");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570926679", true);
    }

    @Test
    public void test1239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1239");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/1798570898495", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1240");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "142) test1240(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1241");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
// flaky "143) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "84) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "44) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "21) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932188" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570932188");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList15);
    }

    @Test
    public void test1242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1242");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        versionedStore2.failVersion("/1798570895030");
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass19 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "144) test1242(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932205" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932205");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNull(str18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1243");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "145) test1243(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "85) test1243(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "45) test1243(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932222" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570932222");
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1244");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895371");
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str15 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "146) test1244(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str14);
// flaky "86) test1244(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932238" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570932238");
    }

    @Test
    public void test1245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1245");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570885370", false);
        java.lang.String str4 = versionedStore2.versionPath(1L);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1");
    }

    @Test
    public void test1246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1246");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570890182");
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long6);
// flaky "147) test1246(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570932273" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570932273");
    }

    @Test
    public void test1247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1247");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570900280");
        java.lang.String str6 = versionedStore2.versionPath((long) 0);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/0" + "'", str6, "/0");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test1248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1248");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.cleanup((int) '#');
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "148) test1248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570932304" + "'", str6, "/1798570932304");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1249");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/-1");
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570916027");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1250");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.createVersion((long) 1);
// flaky "149) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570909925");
// flaky "87) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932354" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570932354");
// flaky "46) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "22) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "9) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test1251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1251");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.succeedVersion("/1798570883996");
        versionedStore2.cleanup();
        java.lang.String str18 = versionedStore2.createVersion((long) (byte) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "150) test1251(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932370" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932370");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test1252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1252");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570910463", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570910463" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570910463");
        org.junit.Assert.assertNotNull(longList4);
    }

    @Test
    public void test1253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1253");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "151) test1253(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570932402" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570932402");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1254");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570889387", false);
    }

    @Test
    public void test1255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1255");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((-1L));
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath(0L);
        versionedStore2.deleteVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "152) test1255(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "88) test1255(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "47) test1255(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test1256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1256");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570889217", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1257");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str15 = versionedStore2.getRoot();
// flaky "153) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570919340");
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "48) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "23) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932464" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570932464");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "10) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "3) test1257(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932464" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570932464");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "hi!" + "'", str15, "hi!");
    }

    @Test
    public void test1258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1258");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884057");
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
// flaky "154) test1258(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798570932484" + "'", str7, "/1798570932484");
// flaky "90) test1258(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/1798570932484" + "'", str8, "/1798570932484");
    }

    @Test
    public void test1259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1259");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570886630", false);
    }

    @Test
    public void test1260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1260");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884960");
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str14 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str16 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str20 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str20, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
    }

    @Test
    public void test1261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1261");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1262");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898255/1798570922304");
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test1263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1263");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.createVersion((long) ' ');
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884908");
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
    }

    @Test
    public void test1264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1264");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570903197", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1798570896608L);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test1265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1265");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570893021", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test1266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1266");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895785");
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "155) test1266(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "91) test1266(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932615" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570932615");
// flaky "49) test1266(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "24) test1266(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test1267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1267");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath((long) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "156) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "92) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "50) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/35" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/35");
    }

    @Test
    public void test1268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1268");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test1269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1269");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "157) test1269(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "93) test1269(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "51) test1269(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932667" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570932667");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test1270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1270");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570900261", false);
        java.lang.String str4 = versionedStore2.createVersion((long) 100);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/100" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/100");
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test1271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1271");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "158) test1271(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932699" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932699");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
    }

    @Test
    public void test1272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1272");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570912383");
        java.lang.String str9 = versionedStore2.createVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/0/0" + "'", str5, "/0/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/0/52" + "'", str9, "/0/52");
    }

    @Test
    public void test1273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1273");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str11 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "159) test1273(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932731" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932731");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test1274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1274");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((-1L));
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "160) test1274(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570932747" + "'", str6, "/1798570932747");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "" + "'", str9, "");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1275");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.deleteVersion((long) (-1));
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1276");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) 1);
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
// flaky "161) test1276(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798570932778" + "'", str3, "/1798570932778");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1" + "'", str6, "/1");
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1277");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "162) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.createVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570901968");
        java.lang.Class<?> wildcardClass22 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "94) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
// flaky "52) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1278");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 1);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "163) test1278(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932813" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570932813");
// flaky "95) test1278(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1279");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(1L);
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
// flaky "164) test1279(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test1280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1280");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 100);
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.versionPath(100L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "165) test1280(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long10);
// flaky "96) test1280(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test1281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1281");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "166) test1281(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1282");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570923334");
        org.junit.Assert.assertNotNull(longList3);
// flaky "167) test1282(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "97) test1282(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "53) test1282(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932881" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570932881");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1283");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800", true);
        java.lang.String str4 = versionedStore2.createVersion((long) (byte) -1);
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 0);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/-1" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/-1");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/0" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/0");
    }

    @Test
    public void test1284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1284");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((-1L));
        versionedStore2.failVersion("/1798570899249");
        org.junit.Assert.assertNotNull(longList3);
// flaky "168) test1284(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "98) test1284(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570932914" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570932914");
    }

    @Test
    public void test1285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1285");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.String str5 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/100" + "'", str5, "/100");
    }

    @Test
    public void test1286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1286");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str12 = versionedStore2.versionPath(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "169) test1286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "99) test1286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "54) test1286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "25) test1286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test1287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1287");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570906533", true);
        java.lang.String str4 = versionedStore2.createVersion(52L);
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/52");
// flaky "170) test1287(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/1798570932963" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570906533/1798570932963");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1288");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(0);
        versionedStore2.succeedVersion("/1798570903197");
        java.lang.String str10 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "171) test1288(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932979" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570932979");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test1289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1289");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) '#');
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "172) test1289(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1290");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "173) test1290(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.versionPath((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/52");
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "100) test1290(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "55) test1290(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1291");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.succeedVersion("/1798570883996");
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1292");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "174) test1292(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) '4');
        java.lang.String str19 = versionedStore2.versionPath((long) 0);
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "101) test1292(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long17);
// flaky "56) test1292(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1293");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
// flaky "175) test1293(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "hi!" + "'", str17, "hi!");
    }

    @Test
    public void test1294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1294");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 10);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str14 = versionedStore2.createVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570879380");
        org.junit.Assert.assertNotNull(longList3);
// flaky "176) test1294(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "102) test1294(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str13);
// flaky "57) test1294(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933081" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570933081");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1295");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.versionPath((long) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "177) test1295(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933097" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933097");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(longList15);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test1296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1296");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) -1);
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "178) test1296(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "103) test1296(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "58) test1296(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933114" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933114");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "26) test1296(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1297");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
// flaky "179) test1297(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570925146");
        org.junit.Assert.assertNotNull(longList3);
// flaky "104) test1297(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1298");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "180) test1298(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1299");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 10);
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
// flaky "181) test1299(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "105) test1299(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933162" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933162");
// flaky "59) test1299(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "27) test1299(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test1300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1300");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str8 = versionedStore2.createVersion(100L);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570912258");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test1301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1301");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "182) test1301(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.versionPath((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/52");
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "106) test1301(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "60) test1301(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1302");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "183) test1302(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "107) test1302(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "61) test1302(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1303");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 0);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1304");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 1);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/1" + "'", str8, "/1");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1305");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        java.lang.String str9 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 0);
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "184) test1305(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "108) test1305(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1306");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((-1L));
        java.lang.String str10 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(str8);
// flaky "185) test1306(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test1307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1307");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880444/0", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1308");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.getRoot();
// flaky "186) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570919882");
        org.junit.Assert.assertNotNull(longList3);
// flaky "109) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "62) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "28) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933307" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933307");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "11) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test1309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1309");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.versionPath((long) 0);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 100);
// flaky "187) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNotNull(longList3);
// flaky "110) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "63) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "29) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933325" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933325");
        org.junit.Assert.assertNull(long10);
// flaky "12) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1310");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570908214");
// flaky "188) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570918381");
        java.lang.Long long18 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "111) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "64) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "30) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933346" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933346");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test1311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1311");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "189) test1311(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "112) test1311(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "65) test1311(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1312");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(10L);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "190) test1312(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1313");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test1314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1314");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.versionPath((long) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "191) test1314(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "113) test1314(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "66) test1314(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "31) test1314(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test1315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1315");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str18 = versionedStore2.mostRecentVersionPath(10L);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        java.lang.String str22 = versionedStore2.createVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895371");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "192) test1315(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933442" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933442");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertNull(str18);
// flaky "114) test1315(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str22 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933442" + "'", str22, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933442");
    }

    @Test
    public void test1316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1316");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test1317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1317");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "193) test1317(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(longList12);
// flaky "115) test1317(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933478" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570933478");
    }

    @Test
    public void test1318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1318");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570884168", true);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.failVersion("/1798570889217");
        versionedStore2.cleanup((int) (short) 10);
    }

    @Test
    public void test1319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1319");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.deleteVersion((long) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570899311");
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "194) test1319(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
// flaky "116) test1319(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1320");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        versionedStore2.deleteVersion(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570893472");
        java.lang.String str17 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
// flaky "195) test1320(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933531" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570933531");
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1321");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.String str11 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test1322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1322");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 100);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1323");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570919382", false);
    }

    @Test
    public void test1324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1324");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570903235", false);
    }

    @Test
    public void test1325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1325");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "196) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "117) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "67) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test1326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1326");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "197) test1326(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "118) test1326(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test1327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1327");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath(1798570896608L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "198) test1327(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1328");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10/1798570910821", false);
    }

    @Test
    public void test1329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1329");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "199) test1329(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "119) test1329(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "68) test1329(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1330");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.versionPath((long) (short) -1);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "200) test1330(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "120) test1330(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933703" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570933703");
// flaky "69) test1330(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1331");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.versionPath(100L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass9 = longList8.getClass();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1332");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test1333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1333");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "201) test1333(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "121) test1333(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933759" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570933759");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1334");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/100", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1335");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570933307", false);
    }

    @Test
    public void test1336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1336");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) -1);
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1337");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220", true);
    }

    @Test
    public void test1338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1338");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 0);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570913308");
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1339");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570895495", false);
    }

    @Test
    public void test1340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1340");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) -1);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) '4');
        org.junit.Assert.assertNotNull(longList3);
// flaky "202) test1340(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "122) test1340(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1341");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str10 = versionedStore2.versionPath(1L);
        org.junit.Assert.assertNull(long5);
// flaky "203) test1341(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570933889" + "'", str6, "/1798570933889");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/100" + "'", str8, "/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/1" + "'", str10, "/1");
    }

    @Test
    public void test1342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1342");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880822", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1343");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891683");
        java.lang.String str13 = versionedStore2.versionPath((long) 'a');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "204) test1343(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570933923" + "'", str6, "/1798570933923");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/97" + "'", str13, "/97");
    }

    @Test
    public void test1344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1344");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.cleanup();
        versionedStore2.failVersion("/1798570894040");
        java.lang.String str19 = versionedStore2.mostRecentVersionPath((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "205) test1344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "123) test1344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "70) test1344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933940" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570933940");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "32) test1344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "13) test1344(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570933940" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570933940");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str19);
    }

    @Test
    public void test1345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1345");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
// flaky "206) test1345(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898751");
        java.lang.String str14 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "124) test1345(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "71) test1345(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }
}
