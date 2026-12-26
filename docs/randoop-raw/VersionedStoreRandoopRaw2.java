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
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017136");
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "1) test1001(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1002");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017629");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1003");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "2) test1003(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "1) test1003(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290054767" + "'", str11, "/tmp/randoop/VersionedStore/hi!/1798290054767");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1004");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290039408");
        org.junit.Assert.assertNotNull(longList3);
// flaky "3) test1004(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test1005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1005");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.succeedVersion("/0");
        versionedStore2.deleteVersion((long) (short) 0);
        versionedStore2.deleteVersion((long) (short) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
    }

    @Test
    public void test1006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1006");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        versionedStore2.deleteVersion((long) (short) 0);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
    }

    @Test
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1007");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str9 = versionedStore2.versionPath(1L);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "4) test1007(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016772");
        versionedStore2.cleanup((-1));
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
// flaky "2) test1007(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test1008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1008");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "" + "'", str6, "");
        org.junit.Assert.assertNull(str8);
// flaky "5) test1008(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/1798290054865" + "'", str9, "/1798290054865");
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1009");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "6) test1009(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290054883" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290054883");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1010");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1");
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "7) test1010(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "3) test1010(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290054901" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290054901");
    }

    @Test
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1011");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
// flaky "8) test1011(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290044821");
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test1011(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1012");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((-1L));
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012822/100");
// flaky "9) test1012(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1013");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1014");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.createVersion((long) 100);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str16, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1015");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1016");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724", true);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(10L);
        java.lang.String str7 = versionedStore2.versionPath((-1L));
        java.lang.String str9 = versionedStore2.createVersion((-1L));
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (short) -1);
// flaky "10) test1016(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290055066" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290055066");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/-1" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/-1");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/-1");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1017");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1018");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013070", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/97");
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup((-1));
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass10 = longList9.getClass();
        org.junit.Assert.assertNull(str5);
// flaky "11) test1018(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290055104" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290055104");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1019");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str12 = versionedStore2.versionPath((-1L));
        versionedStore2.cleanup((int) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "12) test1019(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "5) test1019(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test1020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1020");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724/10", false);
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1021");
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
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str23 = versionedStore2.versionPath((long) (byte) 10);
        versionedStore2.deleteVersion(10L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "13) test1021(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290055158" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290055158");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str23, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1022");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290027936");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290015101");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1023");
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
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "14) test1023(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1024");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str14 = versionedStore2.versionPath((long) 1);
        versionedStore2.cleanup(0);
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "15) test1024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "6) test1024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1");
// flaky "1) test1024(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290055235" + "'", str17, "/tmp/randoop/VersionedStore/hi!/1798290055235");
    }

    @Test
    public void test1025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1025");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((int) '#');
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1026");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290026521", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1027");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.cleanup(100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test1028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1028");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290016800");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "16) test1028(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290055336" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290055336");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1029");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
// flaky "17) test1029(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290019396");
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "7) test1029(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1030");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017629");
        versionedStore2.cleanup((int) '4');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "" + "'", str9, "");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1031");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1032");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "18) test1032(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "8) test1032(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1033");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.String str6 = versionedStore2.createVersion((long) 10);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup((int) '#');
        java.lang.String str11 = versionedStore2.versionPath((long) 0);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/10" + "'", str6, "/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/0" + "'", str11, "/0");
    }

    @Test
    public void test1034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1034");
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
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) 0);
        versionedStore2.deleteVersion((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test1034(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1035");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long15 = versionedStore2.mostRecentVersion(100L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1036");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) -1);
        java.lang.String str14 = versionedStore2.createVersion((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017872");
        java.lang.String str17 = versionedStore2.getRoot();
        java.lang.Long long19 = versionedStore2.mostRecentVersion(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "20) test1036(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "9) test1036(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str14, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "hi!" + "'", str17, "hi!");
        org.junit.Assert.assertNull(long19);
    }

    @Test
    public void test1037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1037");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (short) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1038");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.String str15 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290048166");
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
// flaky "21) test1038(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/1798290055597" + "'", str15, "/1798290055597");
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test1039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1039");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
// flaky "22) test1039(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290015363");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test1040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1040");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "23) test1040(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290055657" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290055657");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1041");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
// flaky "24) test1041(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798290049516");
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "10) test1041(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1042");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290038173", false);
    }

    @Test
    public void test1043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1043");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
// flaky "25) test1043(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore/hi!/32");
    }

    @Test
    public void test1044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1044");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008866");
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "26) test1044(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1045");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009271/1798290053937", true);
    }

    @Test
    public void test1046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1046");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) '#');
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1047");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.deleteVersion(0L);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) (short) 0);
        versionedStore2.deleteVersion((long) (byte) 0);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test1048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1048");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str17 = versionedStore2.versionPath(10L);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290028315");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str17, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test1049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1049");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((-1));
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "27) test1049(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
// flaky "11) test1049(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1050");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 100);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "28) test1050(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1051");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "" + "'", str6, "");
    }

    @Test
    public void test1052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1052");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "29) test1052(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "12) test1052(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "2) test1052(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1053");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
// flaky "30) test1053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290042904");
        org.junit.Assert.assertNotNull(longList3);
// flaky "13) test1053(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1054");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str7 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str4);
// flaky "31) test1054(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062/1798290056002" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290020062/1798290056002");
    }

    @Test
    public void test1055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1055");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "32) test1055(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test1056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1056");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062", true);
        versionedStore2.cleanup((int) ' ');
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (short) 10);
    }

    @Test
    public void test1057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1057");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290021944", true);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) (byte) 100);
    }

    @Test
    public void test1058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1058");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "" + "'", str9, "");
    }

    @Test
    public void test1059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1059");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "33) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798290047804");
        org.junit.Assert.assertNotNull(longList3);
// flaky "14) test1059(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test1060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1060");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1061");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str4 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1/0" + "'", str4, "/tmp/randoop/VersionedStore/hi!/-1/0");
    }

    @Test
    public void test1062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1062");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str12 = versionedStore2.createVersion((-1L));
        java.lang.String str14 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNull(long4);
// flaky "34) test1062(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056170" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290056170");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test1063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1063");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290021944", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test1064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1064");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "" + "'", str9, "");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1065");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) '4');
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/52");
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1066");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290032751", false);
        java.lang.String str3 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290045669");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032751" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290032751");
    }

    @Test
    public void test1067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1067");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "35) test1067(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1068");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion(0L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "36) test1068(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "15) test1068(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test1069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1069");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion(100L);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) -1);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "" + "'", str11, "");
    }

    @Test
    public void test1070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1070");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1071");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str10);
// flaky "37) test1071(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056375" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290056375");
    }

    @Test
    public void test1072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1072");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290044802", false);
    }

    @Test
    public void test1073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1073");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290035207");
        versionedStore2.deleteVersion((-1L));
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/97");
// flaky "38) test1073(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056449" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290056449");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/0");
    }

    @Test
    public void test1074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1074");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290034972", false);
    }

    @Test
    public void test1075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1075");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "39) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056486" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290056486");
// flaky "16) test1075(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056486" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290056486");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1076");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023236");
        java.lang.String str9 = versionedStore2.versionPath((long) 'a');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/97" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10/97");
    }

    @Test
    public void test1077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1077");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "40) test1077(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056565" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290056565");
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1078");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1");
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "41) test1078(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1079");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test1080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1080");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290023644");
        java.lang.String str18 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        org.junit.Assert.assertNotNull(longList3);
// flaky "42) test1080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "17) test1080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long14);
// flaky "3) test1080(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str18, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1081");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 10);
        versionedStore2.deleteVersion((long) (short) 1);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "43) test1081(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1082");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str16 = versionedStore2.createVersion((long) '4');
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290028797");
        java.lang.String str21 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/52");
// flaky "44) test1082(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290056718" + "'", str21, "/tmp/randoop/VersionedStore/hi!/0/1798290056718");
    }

    @Test
    public void test1083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1083");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.cleanup(100);
        java.lang.String str9 = versionedStore2.createVersion((long) 'a');
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/97" + "'", str9, "/97");
    }

    @Test
    public void test1084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1084");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290013815");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290036226");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test1085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1085");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1086");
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
// flaky "45) test1086(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList20 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass21 = longList20.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "18) test1086(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNotNull(longList20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1087");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str3, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1088");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290032751", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032751" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290032751");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290032751" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290032751");
    }

    @Test
    public void test1089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1089");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008792/1798290014727", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test1090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1090");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.createVersion(0L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/0");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1091");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.versionPath((long) (short) 1);
// flaky "46) test1091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/-1");
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "19) test1091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1");
// flaky "4) test1091(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long10 + "' != '" + (-1L) + "'", long10 == (-1L));
    }

    @Test
    public void test1092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1092");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290016447");
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) '4');
// flaky "47) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290056903" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290056903");
// flaky "20) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "5) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290056904" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290056904");
// flaky "1) test1092(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long12 + "' != '" + (-1L) + "'", long12 == (-1L));
    }

    @Test
    public void test1093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1093");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290053691");
        org.junit.Assert.assertNotNull(longList3);
// flaky "48) test1093(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1094");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724", true);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.versionPath((long) (short) 100);
// flaky "49) test1094(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290056942" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290056942");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/100" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/100");
    }

    @Test
    public void test1095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1095");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1");
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "50) test1095(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test1096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1096");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath(10L);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test1097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1097");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "51) test1097(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str14 = versionedStore2.createVersion((long) 10);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.lang.String str19 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "21) test1097(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long18);
// flaky "6) test1097(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290056997" + "'", str19, "/tmp/randoop/VersionedStore/hi!/1798290056997");
    }

    @Test
    public void test1098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1098");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290034248");
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
// flaky "52) test1098(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1099");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290017607", true);
    }

    @Test
    public void test1100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1100");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((-1L));
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1101");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290010943", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.createVersion();
// flaky "53) test1101(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290010943/1798290057087" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290010943/1798290057087");
    }

    @Test
    public void test1102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1102");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290010943", false);
        versionedStore2.cleanup(0);
        java.lang.String str6 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290010943/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290010943/-1");
    }

    @Test
    public void test1103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1103");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (short) 0);
        org.junit.Assert.assertNull(long4);
// flaky "54) test1103(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290057121" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290057121");
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1104");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1105");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "55) test1105(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1106");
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
        versionedStore2.cleanup();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        java.lang.String str23 = versionedStore2.createVersion((long) '4');
        org.junit.Assert.assertNotNull(longList3);
// flaky "56) test1106(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNull(long19);
        org.junit.Assert.assertNull(long21);
// flaky "22) test1106(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/52" + "'", str23, "/tmp/randoop/VersionedStore/hi!/52");
    }

    @Test
    public void test1107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1107");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
// flaky "57) test1107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798290012120");
        java.lang.String str16 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "23) test1107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "7) test1107(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1108");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290017022", false);
    }

    @Test
    public void test1109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1109");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", false);
        java.lang.String str4 = versionedStore2.createVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0/-1" + "'", str4, "/0/-1");
    }

    @Test
    public void test1110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1110");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008792/1798290014727", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(100);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1111");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.versionPath(0L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "58) test1111(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290036267");
        org.junit.Assert.assertNotNull(longList3);
// flaky "24) test1111(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "8) test1111(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "2) test1111(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1112");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290022812", false);
    }

    @Test
    public void test1113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1113");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        versionedStore2.deleteVersion(10L);
        versionedStore2.deleteVersion((long) (short) 1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1114");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test1115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1115");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 'a');
// flaky "59) test1115(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290056718");
        org.junit.Assert.assertNotNull(longList3);
// flaky "25) test1115(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1116");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.versionPath((-1L));
        versionedStore2.cleanup();
// flaky "60) test1116(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825/1798290057438" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825/1798290057438");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825/-1" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825/-1");
    }

    @Test
    public void test1117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1117");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(1L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/10/100/1798290048133");
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test1118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1118");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (short) 10);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "61) test1118(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290057470" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290057470");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1119");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "" + "'", str6, "");
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1120");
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
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str18 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290041855");
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "62) test1120(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "26) test1120(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str18 + "' != '" + "hi!" + "'", str18, "hi!");
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test1121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1121");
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
        versionedStore2.cleanup((int) (short) 100);
        java.lang.Class<?> wildcardClass19 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "63) test1121(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "27) test1121(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "9) test1121(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057525" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290057525");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1122");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290014041", false);
    }

    @Test
    public void test1123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1123");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion(1L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290036226");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1124");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290056565", false);
    }

    @Test
    public void test1125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1125");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test1125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "28) test1125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "10) test1125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057612" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290057612");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "3) test1125(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057612" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1798290057612");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1126");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "65) test1126(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "29) test1126(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "11) test1126(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1127");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290053170", true);
    }

    @Test
    public void test1128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1128");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290018676");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test1129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1129");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
// flaky "66) test1129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/10/100/0");
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) '4');
        versionedStore2.deleteVersion((long) (-1));
// flaky "30) test1129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057684" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290057684");
// flaky "12) test1129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "4) test1129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "1) test1129(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1130");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290033369");
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290027825/1798290057438");
        org.junit.Assert.assertNull(long4);
// flaky "67) test1130(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290057719" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290057719");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1131");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "68) test1131(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "31) test1131(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "13) test1131(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test1132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1132");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1133");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
// flaky "69) test1133(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290019710");
        java.lang.String str17 = versionedStore2.createVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "32) test1133(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
// flaky "14) test1133(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str17, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1134");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(1L);
        java.lang.String str5 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
// flaky "70) test1134(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012822/1798290057792" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012822/1798290057792");
    }

    @Test
    public void test1135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1135");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.versionPath((long) ' ');
        versionedStore2.deleteVersion((-1L));
        java.lang.String str19 = versionedStore2.createVersion(0L);
        java.lang.Long long21 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str22 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "71) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
// flaky "33) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str15, "/tmp/randoop/VersionedStore/hi!/32");
// flaky "15) test1135(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long21);
        org.junit.Assert.assertNull(str22);
    }

    @Test
    public void test1136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1136");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) 0);
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.RuntimeException; message:  is not a valid version");
        } catch (java.lang.RuntimeException e) {
            // Expected exception.
        }
// flaky "72) test1136(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057844" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290057844");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test1137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1137");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str14 = versionedStore2.versionPath(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "73) test1137(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str12);
// flaky "34) test1137(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str14, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1138");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) ' ');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290045783");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test1139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1139");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.String str4 = versionedStore2.createVersion((long) (byte) -1);
        java.lang.String str6 = versionedStore2.versionPath((long) ' ');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1798290012120/-1" + "'", str4, "/1798290012120/-1");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798290012120/32" + "'", str6, "/1798290012120/32");
    }

    @Test
    public void test1140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1140");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) '4');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) '4');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/52");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1141");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 1);
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 1);
        org.junit.Assert.assertNull(long4);
// flaky "74) test1141(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290057959" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290057959");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/1");
    }

    @Test
    public void test1142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1142");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        versionedStore2.cleanup((int) '#');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1143");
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
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "75) test1143(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "35) test1143(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
// flaky "16) test1143(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290057995" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290057995");
        org.junit.Assert.assertNull(long21);
    }

    @Test
    public void test1144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1144");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) '4');
// flaky "76) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058014" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290058014");
// flaky "36) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "17) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058014" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290058014");
// flaky "5) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1");
// flaky "2) test1144(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058014" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290058014");
    }

    @Test
    public void test1145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1145");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test1146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1146");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290048807", true);
    }

    @Test
    public void test1147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1147");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.cleanup((-1));
        versionedStore2.cleanup(100);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
// flaky "77) test1147(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/1798290058071" + "'", str9, "/1798290058071");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1148");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "78) test1148(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1149");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "79) test1149(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1150");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1151");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.versionPath((long) (short) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1" + "'", str7, "/1");
    }

    @Test
    public void test1152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1152");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str10);
// flaky "80) test1152(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058184" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1798290058184");
    }

    @Test
    public void test1153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1153");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009271", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (byte) 100);
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNull(long4);
// flaky "81) test1153(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290009271/1798290058202" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290009271/1798290058202");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290009271/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290009271/100");
    }

    @Test
    public void test1154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1154");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290027693");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1155");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290020286");
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/100" + "'", str10, "/100");
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1156");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 'a');
        java.lang.String str13 = versionedStore2.createVersion((long) (short) 1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "82) test1156(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "37) test1156(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058257" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290058257");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(str11);
// flaky "18) test1156(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1157");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1158");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) 0);
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
// flaky "83) test1158(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058297" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290058297");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
// flaky "38) test1158(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058297" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290058297");
    }

    @Test
    public void test1159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1159");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        versionedStore2.deleteVersion((long) (short) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290057121");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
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
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((-1L));
// flaky "84) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290031160");
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "39) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "19) test1160(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058352" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1798290058352");
    }

    @Test
    public void test1161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1161");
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
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290052179");
        java.lang.String str25 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "85) test1161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "40) test1161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
// flaky "20) test1161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058371" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290058371");
        org.junit.Assert.assertNull(long21);
// flaky "6) test1161(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str25 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058371" + "'", str25, "/tmp/randoop/VersionedStore/hi!/1798290058371");
    }

    @Test
    public void test1162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1162");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "86) test1162(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1163");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009271", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019626");
    }

    @Test
    public void test1164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1164");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.getRoot();
        java.lang.String str16 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "87) test1164(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290058424" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290058424");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1165");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "88) test1165(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str14 = versionedStore2.createVersion((long) 10);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long20 = versionedStore2.mostRecentVersion((long) 0);
// flaky "41) test1165(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290046847");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "21) test1165(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long18);
        org.junit.Assert.assertNull(long20);
    }

    @Test
    public void test1166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1166");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str9 = versionedStore2.versionPath((long) (byte) 0);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290020286");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10/0");
    }

    @Test
    public void test1167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1167");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(100L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290044240");
// flaky "89) test1167(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1168");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.versionPath(10L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test1169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1169");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.deleteVersion((long) 1);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1170");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290019626", true);
        versionedStore2.failVersion("/1798290038154");
        java.lang.String str6 = versionedStore2.createVersion(0L);
        java.lang.String str8 = versionedStore2.versionPath((long) 1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290019626/0" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290019626/0");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290019626/1" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/1798290019626/1");
    }

    @Test
    public void test1171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1171");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion((long) 'a');
        versionedStore2.cleanup();
        java.lang.String str15 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test1171(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "42) test1171(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/97" + "'", str12, "/tmp/randoop/VersionedStore/hi!/97");
// flaky "22) test1171(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1172");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.createVersion((long) 'a');
        java.lang.String str11 = versionedStore2.createVersion((long) 1);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "91) test1172(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290058589" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290058589");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/97");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1");
    }

    @Test
    public void test1173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1173");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012509", false);
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
// flaky "92) test1173(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012509/1798290058608" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290012509/1798290058608");
    }

    @Test
    public void test1174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1174");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str15 = versionedStore2.createVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "93) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "43) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "23) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str13);
// flaky "7) test1174(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str15, "/tmp/randoop/VersionedStore/hi!/32");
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
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.versionPath(10L);
        versionedStore2.deleteVersion(0L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290046940");
        java.lang.String str21 = versionedStore2.mostRecentVersionPath((long) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "94) test1175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "44) test1175(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test1176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1176");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "95) test1176(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1177");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.versionPath(0L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "96) test1177(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "45) test1177(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "24) test1177(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "hi!" + "'", str17, "hi!");
    }

    @Test
    public void test1178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1178");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290050258", false);
    }

    @Test
    public void test1179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1179");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        java.lang.String str10 = versionedStore2.createVersion((long) (-1));
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/-1" + "'", str10, "/-1");
    }

    @Test
    public void test1180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1180");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290040141");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "97) test1180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "46) test1180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058753" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290058753");
// flaky "25) test1180(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058754" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290058754");
    }

    @Test
    public void test1181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1181");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "98) test1181(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290058771" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290058771");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1182");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009271", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (byte) 100);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test1183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1183");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        versionedStore2.deleteVersion((long) 'a');
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1184");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) -1);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test1185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1185");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.versionPath((long) (byte) 1);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "" + "'", str8, "");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/1" + "'", str10, "/1");
        org.junit.Assert.assertNull(long11);
// flaky "99) test1185(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/1798290058862" + "'", str12, "/1798290058862");
    }

    @Test
    public void test1186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1186");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1187");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) 'a');
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019075");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/97");
    }

    @Test
    public void test1188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1188");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) ' ');
// flaky "100) test1188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290050382");
        org.junit.Assert.assertNotNull(longList3);
// flaky "47) test1188(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 0L + "'", long4 == 0L);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test1189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1189");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 'a');
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "101) test1189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "48) test1189(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058971" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290058971");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1190");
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
        versionedStore2.cleanup((int) (short) 100);
        java.lang.Long long20 = versionedStore2.mostRecentVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "102) test1190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "49) test1190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "26) test1190(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290058989" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290058989");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long20);
    }

    @Test
    public void test1191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1191");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) 0);
        versionedStore2.deleteVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "103) test1191(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1192");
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
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "104) test1192(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "50) test1192(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
// flaky "27) test1192(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059046" + "'", str14, "/tmp/randoop/VersionedStore/hi!/1798290059046");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test1193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1193");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) ' ');
// flaky "105) test1193(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test1194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1194");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
// flaky "106) test1194(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059082" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290059082");
// flaky "51) test1194(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059082" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290059082");
    }

    @Test
    public void test1195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1195");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) 100);
        java.lang.String str16 = versionedStore2.createVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "107) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "52) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "28) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059116" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290059116");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
// flaky "8) test1195(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test1196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1196");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1197");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        versionedStore2.cleanup((int) (byte) -1);
// flaky "108) test1197(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290008866/52");
    }

    @Test
    public void test1198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1198");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
// flaky "109) test1198(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290046683");
        org.junit.Assert.assertNotNull(longList3);
// flaky "53) test1198(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "29) test1198(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "9) test1198(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059168" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290059168");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1199");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.versionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/100" + "'", str10, "/100");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1200");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "110) test1200(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059204" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290059204");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1201");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/0", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str6 = versionedStore2.versionPath((long) (short) 10);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/0/10" + "'", str6, "/0/10");
    }

    @Test
    public void test1202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1202");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "111) test1202(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059242" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290059242");
// flaky "54) test1202(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059242" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290059242");
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test1203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1203");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "112) test1203(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1204");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.versionPath((long) '#');
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/35" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10/35");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1205");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "113) test1205(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1206");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "114) test1206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
// flaky "55) test1206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "30) test1206(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1207");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008792/1798290014727");
        java.lang.String str12 = versionedStore2.createVersion((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "115) test1207(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
// flaky "56) test1207(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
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
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) -1);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str16 = versionedStore2.createVersion((long) '4');
        java.lang.String str18 = versionedStore2.versionPath((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "116) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "57) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(long14);
// flaky "31) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/52" + "'", str16, "/tmp/randoop/VersionedStore/hi!/52");
// flaky "10) test1208(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str18, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1209");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(0L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "117) test1209(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test1210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1210");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.cleanup();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1211");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "118) test1211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "58) test1211(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1212");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
// flaky "119) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/1798290049516");
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "59) test1212(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test1213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1213");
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
        java.lang.Long long20 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList21 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "120) test1213(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059453" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290059453");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/0");
        org.junit.Assert.assertNull(long20);
        org.junit.Assert.assertNotNull(longList21);
    }

    @Test
    public void test1214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1214");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290028315");
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "121) test1214(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
// flaky "60) test1214(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test1215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1215");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.versionPath((long) 'a');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
// flaky "122) test1215(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059490" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290059490");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/97" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/97");
    }

    @Test
    public void test1216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1216");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
// flaky "123) test1216(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059507" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290059507");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1217");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290038346");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1218");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
// flaky "124) test1218(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1219");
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
// flaky "125) test1219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290019396");
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290019666");
        org.junit.Assert.assertNotNull(longList3);
// flaky "61) test1219(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1220");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.createVersion(0L);
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
// flaky "126) test1220(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/1798290059576" + "'", str5, "/1798290059576");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/0" + "'", str7, "/0");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "" + "'", str8, "");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1221");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1222");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long13 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str15 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "127) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long13);
// flaky "62) test1222(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1223");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "128) test1223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "63) test1223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "32) test1223(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059630" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290059630");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1224");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290035947", false);
    }

    @Test
    public void test1225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1225");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str6 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "hi!" + "'", str6, "hi!");
    }

    @Test
    public void test1226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1226");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup(0);
        java.lang.String str15 = versionedStore2.getRoot();
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((-1L));
        java.lang.Long long18 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test1227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1227");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016772");
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "129) test1227(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1228");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290026521", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str5 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290026521" + "'", str5, "/tmp/randoop/VersionedStore/hi!/1798290026521");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1229");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290015101");
        versionedStore2.cleanup((int) 'a');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290057121");
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test1230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1230");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion(0L);
        java.lang.String str14 = versionedStore2.versionPath(10L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/0");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test1231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1231");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "130) test1231(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "64) test1231(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059768" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290059768");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1232");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup(0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/1798290058862");
// flaky "131) test1232(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1233");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "132) test1233(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str14 = versionedStore2.createVersion((long) 10);
        versionedStore2.deleteVersion((long) (byte) -1);
        java.util.List<java.lang.Long> longList17 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "65) test1233(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList17);
    }

    @Test
    public void test1234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1234");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
// flaky "133) test1234(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test1235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1235");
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
        java.lang.String str21 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str23 = versionedStore2.createVersion((long) (byte) 100);
// flaky "134) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290035033");
        org.junit.Assert.assertNotNull(longList3);
// flaky "66) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "33) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "11) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore/hi!/1");
// flaky "3) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str21, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "1) test1235(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str23, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1236");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "135) test1236(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059856" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290059856");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1237");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.String str13 = versionedStore2.versionPath((long) 'a');
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "136) test1237(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "67) test1237(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "34) test1237(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059873" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290059873");
        org.junit.Assert.assertNotNull(longList9);
// flaky "12) test1237(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/97" + "'", str13, "/tmp/randoop/VersionedStore/hi!/97");
    }

    @Test
    public void test1238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1238");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017607");
// flaky "137) test1238(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290017582");
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "68) test1238(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1239");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.deleteVersion((long) 'a');
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str5);
// flaky "138) test1239(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290059908" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/1798290059908");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1240");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "139) test1240(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "69) test1240(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "35) test1240(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290059944" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290059944");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test1241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1241");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str12 = versionedStore2.createVersion((long) '#');
// flaky "140) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290015363");
        org.junit.Assert.assertNotNull(longList3);
// flaky "70) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "36) test1241(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/35" + "'", str12, "/tmp/randoop/VersionedStore/hi!/35");
    }

    @Test
    public void test1242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1242");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) '4');
// flaky "141) test1242(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290033566");
        org.junit.Assert.assertNotNull(longList3);
// flaky "71) test1242(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1243");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 1);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1244");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
// flaky "142) test1244(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test1245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1245");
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
        versionedStore2.deleteVersion(0L);
// flaky "143) test1245(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290019075");
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str23 = versionedStore2.versionPath(1L);
        java.lang.Class<?> wildcardClass24 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "72) test1245(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "37) test1245(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "13) test1245(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str23, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1246");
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
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
// flaky "144) test1246(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290053636");
        org.junit.Assert.assertNotNull(longList3);
// flaky "73) test1246(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "38) test1246(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1247");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) '#');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.Long long14 = versionedStore2.mostRecentVersion(100L);
        java.lang.String str16 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "145) test1247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long14);
// flaky "74) test1247(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1248");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        versionedStore2.deleteVersion((long) '#');
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
// flaky "146) test1248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290018945");
        org.junit.Assert.assertNotNull(longList3);
// flaky "75) test1248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "39) test1248(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1249");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.cleanup(0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "147) test1249(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "76) test1249(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060143" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290060143");
    }

    @Test
    public void test1250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1250");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.versionPath((long) (short) -1);
        java.lang.String str11 = versionedStore2.versionPath((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
// flaky "148) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060162" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290060162");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/32" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/32");
// flaky "77) test1250(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060162" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290060162");
    }

    @Test
    public void test1251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1251");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "149) test1251(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "78) test1251(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test1252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1252");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 10);
        versionedStore2.deleteVersion((long) (short) 1);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290044783");
        versionedStore2.cleanup((int) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "150) test1252(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test1253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1253");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str12 = versionedStore2.versionPath((-1L));
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "151) test1253(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "79) test1253(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1254");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290052129", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test1255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1255");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1256");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290029177", true);
    }

    @Test
    public void test1257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1257");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1258");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "152) test1258(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "80) test1258(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "40) test1258(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060334" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290060334");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1259");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/-1", false);
        java.lang.String str3 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str3, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test1260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1260");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((-1L));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1261");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062/-1", false);
    }

    @Test
    public void test1262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1262");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290008252", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.Class<?> wildcardClass7 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1263");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014947");
        versionedStore2.cleanup((int) '4');
        versionedStore2.deleteVersion(10L);
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "153) test1263(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "81) test1263(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "41) test1263(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1264");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long4);
// flaky "154) test1264(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060448" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290060448");
        org.junit.Assert.assertNotNull(longList6);
// flaky "82) test1264(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060448" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290060448");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/-1");
// flaky "42) test1264(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060448" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290060448");
    }

    @Test
    public void test1265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1265");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290053751");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test1266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1266");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion((long) 100);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/100" + "'", str7, "/100");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1267");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014947");
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) (short) -1);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Long long20 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "155) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "83) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "43) test1267(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNull(long20);
    }

    @Test
    public void test1268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1268");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
// flaky "156) test1268(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060526" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290060526");
    }

    @Test
    public void test1269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1269");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str15 = versionedStore2.createVersion(1L);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "157) test1269(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060545" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290060545");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1270");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290054007");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
    }

    @Test
    public void test1271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1271");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass11 = longList10.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1272");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724/0", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test1273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1273");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str4 = versionedStore2.versionPath(1L);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1" + "'", str4, "/tmp/randoop/VersionedStore/hi!/10/1");
    }

    @Test
    public void test1274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1274");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013069", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1275");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290037424");
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/-1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10/-1");
    }

    @Test
    public void test1276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1276");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.deleteVersion((-1L));
        versionedStore2.deleteVersion((long) 1);
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) 10);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test1277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1277");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
// flaky "158) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/10/100/0");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(100L);
        java.lang.String str13 = versionedStore2.createVersion((long) 1);
// flaky "84) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060724" + "'", str3, "/tmp/randoop/VersionedStore/hi!/1798290060724");
// flaky "44) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "14) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "4) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long11 + "' != '" + 0L + "'", long11 == 0L);
// flaky "2) test1277(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str13, "/tmp/randoop/VersionedStore/hi!/1");
    }

    @Test
    public void test1278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1278");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str6 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062/0" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290020062/0");
    }

    @Test
    public void test1279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1279");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290050363");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1280");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009336");
        versionedStore2.cleanup(0);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009401");
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test1281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1281");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.deleteVersion((long) 100);
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "159) test1281(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1282");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) '4');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str15 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) '#');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1283");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290017607");
// flaky "160) test1283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290017582");
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "85) test1283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 0L + "'", long4 == 0L);
// flaky "45) test1283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long9);
// flaky "15) test1283(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060848" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1798290060848");
    }

    @Test
    public void test1284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1284");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290039123", false);
    }

    @Test
    public void test1285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1285");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNotNull(longList11);
// flaky "161) test1285(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290060905" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/1798290060905");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0/-1");
    }

    @Test
    public void test1286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1286");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013070", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/97");
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290009271/1798290058202");
        org.junit.Assert.assertNull(str5);
// flaky "162) test1286(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290060925" + "'", str6, "/tmp/randoop/VersionedStore/hi!/1798290013070/1798290060925");
    }

    @Test
    public void test1287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1287");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) '4');
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str15 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/52" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/52");
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1288");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1");
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.createVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
// flaky "163) test1288(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290060964" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1798290060964");
// flaky "86) test1288(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0");
    }

    @Test
    public void test1289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1289");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290027958", true);
    }

    @Test
    public void test1290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1290");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/35", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str5 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str4);
// flaky "164) test1290(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/35/1798290061000" + "'", str5, "/35/1798290061000");
    }

    @Test
    public void test1291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1291");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
// flaky "165) test1291(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290052390");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1292");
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
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290025536");
        versionedStore2.succeedVersion("/1798290016574");
        java.lang.String str24 = versionedStore2.mostRecentVersionPath();
        java.lang.String str25 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "166) test1292(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061040" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290061040");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str24);
        org.junit.Assert.assertNull(str25);
    }

    @Test
    public void test1293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1293");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "167) test1293(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str10);
// flaky "87) test1293(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061061" + "'", str11, "/tmp/randoop/VersionedStore/hi!/1798290061061");
// flaky "46) test1293(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061061" + "'", str12, "/tmp/randoop/VersionedStore/hi!/1798290061061");
    }

    @Test
    public void test1294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1294");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) ' ');
        java.lang.String str11 = versionedStore2.createVersion((long) '#');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
// flaky "168) test1294(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/35" + "'", str11, "/tmp/randoop/VersionedStore/hi!/35");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1295");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.createVersion((-1L));
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/-1" + "'", str5, "/tmp/randoop/VersionedStore/hi!/1798290008866/-1");
    }

    @Test
    public void test1296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1296");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290031337", false);
        java.lang.String str4 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290031337/100" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290031337/100");
    }

    @Test
    public void test1297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1297");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "169) test1297(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061140" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/1798290061140");
    }

    @Test
    public void test1298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1298");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290052129", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long5 = versionedStore2.mostRecentVersion(1L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test1299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1299");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.createVersion((long) 'a');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str7 = versionedStore2.createVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/97" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/97");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str7, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
    }

    @Test
    public void test1300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1300");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290017914");
        org.junit.Assert.assertNull(long4);
// flaky "170) test1300(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061212" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0/1798290061212");
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(long9);
// flaky "88) test1300(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061212" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1798290061212");
    }

    @Test
    public void test1301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1301");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test1302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1302");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath((long) (short) 1);
        versionedStore2.cleanup(0);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/1");
    }

    @Test
    public void test1303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1303");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1304");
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
// flaky "171) test1304(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290019396");
        java.lang.String str18 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test1304(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertEquals("'" + str18 + "' != '" + "hi!" + "'", str18, "hi!");
    }

    @Test
    public void test1305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1305");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290026072");
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "172) test1305(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1306");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.String str16 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str18 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        java.lang.Class<?> wildcardClass19 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "173) test1306(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
// flaky "90) test1306(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/-1");
        org.junit.Assert.assertNull(str18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1307");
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
        java.lang.String str21 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "174) test1307(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "91) test1307(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "47) test1307(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore/hi!/1");
// flaky "16) test1307(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str21, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1308");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "175) test1308(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1309");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
// flaky "176) test1309(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1310");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 100);
// flaky "177) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290016696");
        java.util.List<java.lang.Long> longList18 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "92) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "48) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "17) test1310(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(longList18);
    }

    @Test
    public void test1311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1311");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290024047", true);
        java.lang.String str4 = versionedStore2.createVersion((-1L));
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290024047/-1" + "'", str4, "/tmp/randoop/VersionedStore/hi!/0/1798290024047/-1");
    }

    @Test
    public void test1312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1312");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 100);
// flaky "178) test1312(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290015363");
        java.lang.String str11 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str8);
// flaky "93) test1312(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061462" + "'", str11, "/tmp/randoop/VersionedStore/hi!/1798290061462");
    }

    @Test
    public void test1313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1313");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "179) test1313(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str9);
// flaky "94) test1313(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1314");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290020062", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath((long) 100);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290020062/100");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290020062" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290020062");
    }

    @Test
    public void test1315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1315");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/100");
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 1);
        java.lang.Long long15 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str16 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290048919");
        org.junit.Assert.assertNotNull(longList3);
// flaky "180) test1315(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "95) test1315(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test1316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1316");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.versionPath(1L);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "181) test1316(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str5, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertNull(long6);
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
        java.lang.String str9 = versionedStore2.versionPath((long) 100);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.Class<?> wildcardClass15 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "182) test1317(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str9, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1318");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((-1));
        versionedStore2.cleanup((int) ' ');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "183) test1318(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1319");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup((int) (byte) 0);
        versionedStore2.cleanup((-1));
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "184) test1319(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
// flaky "96) test1319(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061609" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1798290061609");
    }

    @Test
    public void test1320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1320");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290013069");
        java.lang.String str11 = versionedStore2.versionPath(0L);
        versionedStore2.deleteVersion((long) 10);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/0" + "'", str11, "/0");
    }

    @Test
    public void test1321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1321");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290044602");
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
    }

    @Test
    public void test1322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1322");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 0);
// flaky "185) test1322(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290023369");
        java.lang.String str14 = versionedStore2.createVersion((long) 10);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (byte) 1);
        java.lang.String str20 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        java.lang.Long long23 = versionedStore2.mostRecentVersion((long) 100);
        java.lang.String str24 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "97) test1322(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNull(str16);
        org.junit.Assert.assertNull(long18);
        org.junit.Assert.assertNull(str20);
        org.junit.Assert.assertNull(long21);
        org.junit.Assert.assertNull(long23);
        org.junit.Assert.assertNull(str24);
    }

    @Test
    public void test1323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1323");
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
        java.lang.String str23 = versionedStore2.versionPath((long) 10);
        java.lang.String str25 = versionedStore2.versionPath(0L);
        java.lang.String str27 = versionedStore2.createVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "186) test1323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "98) test1323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList18);
// flaky "49) test1323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str23 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str23, "/tmp/randoop/VersionedStore/hi!/10");
// flaky "18) test1323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str25 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str25, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "5) test1323(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str27 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str27, "/tmp/randoop/VersionedStore/hi!/32");
    }

    @Test
    public void test1324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1324");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290012219", true);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(10L);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test1325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1325");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) '4');
        java.lang.String str13 = versionedStore2.versionPath((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "187) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "99) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "50) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061740" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290061740");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long11);
// flaky "19) test1325(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/32" + "'", str13, "/tmp/randoop/VersionedStore/hi!/32");
    }

    @Test
    public void test1326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1326");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "188) test1326(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061761" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290061761");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1327");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion(100L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) 'a');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/32" + "'", str7, "/32");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test1328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1328");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100/100", true);
    }

    @Test
    public void test1329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1329");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.cleanup(0);
        java.lang.Class<?> wildcardClass16 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "189) test1329(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061827" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290061827");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1330");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009271/1798290058202", false);
    }

    @Test
    public void test1331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1331");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
// flaky "190) test1331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290012535");
        java.lang.String str19 = versionedStore2.getRoot();
        java.lang.String str20 = versionedStore2.createVersion();
        java.lang.Long long21 = versionedStore2.mostRecentVersion();
        java.lang.String str22 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "100) test1331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "51) test1331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "hi!" + "'", str19, "hi!");
// flaky "20) test1331(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290061868" + "'", str20, "/tmp/randoop/VersionedStore/hi!/1798290061868");
        org.junit.Assert.assertNull(long21);
        org.junit.Assert.assertNull(str22);
    }

    @Test
    public void test1332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1332");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290021944", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (short) 1);
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) '4');
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290021944/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290021944/10");
    }

    @Test
    public void test1333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1333");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 1);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1");
        org.junit.Assert.assertNull(str15);
// flaky "191) test1333(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290061913" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/1798290061913");
    }

    @Test
    public void test1334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1334");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str12 = versionedStore2.versionPath((long) 10);
        java.lang.String str14 = versionedStore2.versionPath((-1L));
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str12, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/-1");
    }

    @Test
    public void test1335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1335");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290051062");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1336");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str4 = versionedStore2.createVersion();
// flaky "192) test1336(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798290061975" + "'", str3, "/1798290061975");
// flaky "101) test1336(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1798290061975" + "'", str4, "/1798290061975");
    }

    @Test
    public void test1337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1337");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.versionPath((-1L));
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
// flaky "193) test1337(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798290061994" + "'", str7, "/1798290061994");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/-1" + "'", str9, "/-1");
    }

    @Test
    public void test1338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1338");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290016175");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290059944");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test1339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1339");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290009401/1", true);
        java.lang.String str4 = versionedStore2.createVersion((long) (-1));
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290009401/1/-1" + "'", str4, "/tmp/randoop/VersionedStore/hi!/0/1798290009401/1/-1");
    }

    @Test
    public void test1340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1340");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "194) test1340(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062056" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290062056");
    }

    @Test
    public void test1341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1341");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/97", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test1342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1342");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290008092");
        java.lang.String str10 = versionedStore2.createVersion();
        java.lang.String str12 = versionedStore2.versionPath((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290043049");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "195) test1342(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062097" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1798290062097");
// flaky "102) test1342(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore/hi!/-1" + "'", str12, "/tmp/randoop/VersionedStore/hi!/-1");
    }

    @Test
    public void test1343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1343");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str15 = versionedStore2.createVersion((long) 100);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str15, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1344");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/10/100/1798290015076");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str6, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test1345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1345");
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
// flaky "196) test1345(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290016946");
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290041420");
        org.junit.Assert.assertNotNull(longList3);
// flaky "103) test1345(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test1346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1346");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath(100L);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test1347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1347");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290014830", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
// flaky "197) test1347(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290014830/1798290062201" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290014830/1798290062201");
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test1348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1348");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290015534", false);
    }

    @Test
    public void test1349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1349");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.versionPath(1L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "198) test1349(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062237" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290062237");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1");
    }

    @Test
    public void test1350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1350");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str16 = versionedStore2.createVersion((long) (-1));
        versionedStore2.deleteVersion(100L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/32" + "'", str8, "/32");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/-1" + "'", str16, "/-1");
    }

    @Test
    public void test1351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1351");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290009109");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.createVersion();
        java.lang.String str16 = versionedStore2.getRoot();
// flaky "199) test1351(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/0/1798290024047/1");
        org.junit.Assert.assertNotNull(longList3);
// flaky "104) test1351(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
// flaky "52) test1351(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062276" + "'", str15, "/tmp/randoop/VersionedStore/hi!/1798290062276");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test1352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1352");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/10");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/1798290014947");
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) (short) -1);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "200) test1352(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "105) test1352(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "53) test1352(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore/hi!/100");
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1353");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 100);
// flaky "201) test1353(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290015363");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290016089");
        java.lang.String str14 = versionedStore2.versionPath(100L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str8);
// flaky "106) test1353(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str14, "/tmp/randoop/VersionedStore/hi!/100");
    }

    @Test
    public void test1354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1354");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/1798290018786");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "202) test1354(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062335" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0/1798290062335");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str13);
// flaky "107) test1354(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062335" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1798290062335");
    }

    @Test
    public void test1355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1355");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798290012120/32", false);
    }

    @Test
    public void test1356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1356");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290051062", false);
    }

    @Test
    public void test1357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1357");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290029453", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1358");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) ' ');
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test1359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1359");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test1360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1360");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1361");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.versionPath(100L);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str14 = versionedStore2.createVersion((long) '#');
        java.lang.String str16 = versionedStore2.versionPath((long) (byte) -1);
        java.util.List<java.lang.Long> longList17 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/35" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/35");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/-1" + "'", str16, "/tmp/randoop/VersionedStore/hi!/0/-1");
        org.junit.Assert.assertNotNull(longList17);
    }

    @Test
    public void test1362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1362");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 1);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath(100L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290020989");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1363");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "203) test1363(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290014016");
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "108) test1363(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "54) test1363(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "21) test1363(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062501" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290062501");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1364");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test1365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1365");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "204) test1365(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062543" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290062543");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
// flaky "109) test1365(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062543" + "'", str14, "/tmp/randoop/VersionedStore/hi!/0/1798290062543");
    }

    @Test
    public void test1366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1366");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList4);
    }

    @Test
    public void test1367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1367");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012724", true);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(10L);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
// flaky "205) test1367(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290062579" + "'", str3, "/tmp/randoop/VersionedStore/hi!/0/1798290012724/1798290062579");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test1368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1368");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str13 = versionedStore2.createVersion();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath(100L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore/hi!/10/100");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNull(long12);
// flaky "206) test1368(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/1798290062597" + "'", str13, "/tmp/randoop/VersionedStore/hi!/10/1798290062597");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test1369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1369");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        versionedStore2.deleteVersion(0L);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1370");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290053751", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test1371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1371");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/10", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test1372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1372");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290027148", false);
        versionedStore2.cleanup();
    }

    @Test
    public void test1373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1373");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/-1");
        java.lang.String str7 = versionedStore2.createVersion((long) ' ');
        java.lang.String str9 = versionedStore2.versionPath((long) (-1));
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        java.lang.Long long13 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str14 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/32" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/32");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/-1" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10/-1");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1374");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290047048", false);
    }

    @Test
    public void test1375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1375");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.versionPath(0L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "207) test1375(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "110) test1375(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "55) test1375(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test1376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1376");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/10");
// flaky "208) test1376(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062782" + "'", str7, "/tmp/randoop/VersionedStore/hi!/0/1798290062782");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test1377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1377");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290013070/1798290044783", true);
    }

    @Test
    public void test1378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1378");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0");
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test1379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1379");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) 'a');
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/97" + "'", str10, "/97");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test1380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1380");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "209) test1380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
// flaky "111) test1380(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062864" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290062864");
    }

    @Test
    public void test1381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1381");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/10/100", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.versionPath((long) (short) 10);
        java.lang.String str7 = versionedStore2.createVersion((long) (short) 1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (short) -1);
// flaky "210) test1381(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/1798290062887" + "'", str3, "/tmp/randoop/VersionedStore/hi!/10/100/1798290062887");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/10" + "'", str5, "/tmp/randoop/VersionedStore/hi!/10/100/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10/100/1" + "'", str7, "/tmp/randoop/VersionedStore/hi!/10/100/1");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test1382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1382");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 'a');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "211) test1382(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore/hi!/0");
// flaky "112) test1382(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore/hi!/100");
// flaky "56) test1382(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290062909" + "'", str8, "/tmp/randoop/VersionedStore/hi!/1798290062909");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test1383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1383");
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
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore/hi!/1798290025536");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore/hi!/0/35");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore/hi!/0/100");
// flaky "212) test1383(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290062929" + "'", str11, "/tmp/randoop/VersionedStore/hi!/0/1798290062929");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore/hi!/0/10");
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/10" + "'", str19, "/tmp/randoop/VersionedStore/hi!/0/10");
    }

    @Test
    public void test1384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1384");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (byte) 100);
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1385");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "213) test1385(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore/hi!/10");
    }

    @Test
    public void test1386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1386");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0/1798290012822", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(1L);
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 100);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test1387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1387");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/1798290008866", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) '#');
        versionedStore2.deleteVersion((long) 1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/52" + "'", str4, "/tmp/randoop/VersionedStore/hi!/1798290008866/52");
        org.junit.Assert.assertNull(long5);
// flaky "214) test1387(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290063012" + "'", str9, "/tmp/randoop/VersionedStore/hi!/1798290008866/1798290063012");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test1388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw2.test1388");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(10L);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
// flaky "215) test1388(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw2)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore/hi!/0/1798290063032" + "'", str6, "/tmp/randoop/VersionedStore/hi!/0/1798290063032");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str11);
    }
}
