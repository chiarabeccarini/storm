package org.apache.storm.utils.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class VersionedStoreRandoopRaw1 {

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
    public void test0501() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0501");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str15 = versionedStore2.versionPath((long) '4');
        versionedStore2.deleteVersion((long) 100);
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "1) test0501(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "1) test0501(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "1) test0501(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
// flaky "1) test0501(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/52");
    }

    @Test
    public void test0502() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0502");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570901726", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0503() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0503");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570887768", true);
    }

    @Test
    public void test0504() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0504");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570882900");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "" + "'", str13, "");
    }

    @Test
    public void test0505() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0505");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570902008");
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "2) test0505(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570915254" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570915254");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test0506() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0506");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) 'a');
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "3) test0506(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str12);
// flaky "2) test0506(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915288" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570915288");
    }

    @Test
    public void test0507() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0507");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test0507(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "3) test0507(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "2) test0507(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915310" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570915310");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0508() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0508");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "5) test0508(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0509() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0509");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "6) test0509(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str16 = versionedStore2.createVersion((long) (short) 100);
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test0509(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
// flaky "3) test0509(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0510() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0510");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/32");
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
// flaky "7) test0510(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570885370");
        java.lang.String str18 = versionedStore2.mostRecentVersionPath((long) (short) -1);
// flaky "5) test0510(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570904260");
        java.lang.String str21 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "4) test0510(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "2) test0510(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "1) test0510(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915381" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570915381");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertNull(str18);
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test0511() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0511");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/97", false);
    }

    @Test
    public void test0512() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0512");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880638");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0513() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0513");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.getRoot();
// flaky "8) test0513(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570904260");
// flaky "6) test0513(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915466" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570915466");
// flaky "5) test0513(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "3) test0513(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
    }

    @Test
    public void test0514() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0514");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.deleteVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "9) test0514(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
// flaky "7) test0514(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0515() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0515");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str17 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "10) test0515(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "8) test0515(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
// flaky "6) test0515(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915505" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/1798570915505");
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0516() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0516");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
    }

    @Test
    public void test0517() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0517");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 100);
        java.lang.String str11 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "11) test0517(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "9) test0517(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0518() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0518");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883536");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1" + "'", str3, "/1");
    }

    @Test
    public void test0519() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0519");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0520() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0520");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.deleteVersion((long) (-1));
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0521() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0521");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0522() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0522");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896144", false);
    }

    @Test
    public void test0523() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0523");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.versionPath((long) ' ');
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
// flaky "12) test0523(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0524() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0524");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.String str12 = versionedStore2.versionPath(52L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/52" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10/52");
    }

    @Test
    public void test0525() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0525");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880356", true);
    }

    @Test
    public void test0526() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0526");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0527() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0527");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion((-1L));
// flaky "13) test0527(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570885219");
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "10) test0527(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0528() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0528");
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
        java.lang.String str15 = versionedStore2.createVersion(1L);
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "14) test0528(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "11) test0528(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915892" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570915892");
// flaky "7) test0528(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0529() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0529");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str6 = versionedStore2.getRoot();
        java.lang.String str7 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "" + "'", str6, "");
// flaky "15) test0529(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798570915919" + "'", str7, "/1798570915919");
    }

    @Test
    public void test0530() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0530");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
// flaky "16) test0530(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915937" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570915937");
// flaky "12) test0530(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "8) test0530(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570915937" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570915937");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0531() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0531");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 10);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "17) test0531(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "13) test0531(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0532() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0532");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 1);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570897002");
// flaky "18) test0532(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1");
    }

    @Test
    public void test0533() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0533");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) '4');
        versionedStore2.deleteVersion((long) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test0533(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "14) test0533(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916027" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570916027");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0534() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0534");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
// flaky "20) test0534(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916045" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916045");
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0535() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0535");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "21) test0535(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "15) test0535(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916063" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570916063");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0536() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0536");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570898190", true);
    }

    @Test
    public void test0537() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0537");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
        versionedStore2.cleanup((-1));
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 100);
// flaky "22) test0537(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916140" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570916140");
// flaky "16) test0537(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "9) test0537(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0538() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0538");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.versionPath((long) (-1));
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0539() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0539");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) -1);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) 'a');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/0" + "'", str8, "/0");
// flaky "23) test0539(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/1798570916175" + "'", str11, "/1798570916175");
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0540() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0540");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "24) test0540(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "17) test0540(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "10) test0540(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916193" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570916193");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0541() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0541");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.String str14 = versionedStore2.versionPath((long) (short) 10);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "25) test0541(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "18) test0541(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0542() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0542");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570894128", false);
        java.lang.String str3 = versionedStore2.createVersion();
        versionedStore2.cleanup(10);
// flaky "26) test0542(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570894128/1798570916228" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570894128/1798570916228");
    }

    @Test
    public void test0543() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0543");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 0);
// flaky "27) test0543(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570914680");
        org.junit.Assert.assertNotNull(longList3);
// flaky "19) test0543(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0544() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0544");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.versionPath((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "28) test0544(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "20) test0544(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916282" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570916282");
        org.junit.Assert.assertNull(long9);
// flaky "11) test0544(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0545() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0545");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0546() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0546");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0547() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0547");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570894776", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0548() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0548");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "29) test0548(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916408" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916408");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0549() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0549");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "30) test0549(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0550() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0550");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1L);
        versionedStore2.deleteVersion((long) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0551() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0551");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570900261", false);
        java.lang.String str4 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/100" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570900261/100");
    }

    @Test
    public void test0552() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0552");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570895030", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str5 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/1798570895030" + "'", str5, "/1798570895030");
    }

    @Test
    public void test0553() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0553");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.versionPath((long) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "31) test0553(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "21) test0553(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/35" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/35");
    }

    @Test
    public void test0554() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0554");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNull(long4);
// flaky "32) test0554(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916564" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916564");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test0555() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0555");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0556() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0556");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.deleteVersion(10L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "33) test0556(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "22) test0556(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "12) test0556(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916601" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570916601");
        org.junit.Assert.assertNotNull(longList9);
// flaky "4) test0556(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0557() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0557");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570896525");
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "34) test0557(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "23) test0557(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0558() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0558");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "35) test0558(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916638" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570916638");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0559() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0559");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str6 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "" + "'", str6, "");
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0560() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0560");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion(0L);
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "36) test0560(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "24) test0560(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "13) test0560(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0561() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0561");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570913940");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "37) test0561(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570916710" + "'", str6, "/1798570916710");
    }

    @Test
    public void test0562() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0562");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 0);
        versionedStore2.cleanup((int) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "38) test0562(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0563() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0563");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570894929", true);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test0564() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0564");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0565() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0565");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891683");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(0L);
        versionedStore2.cleanup();
        java.lang.String str15 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "39) test0565(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570916818" + "'", str6, "/1798570916818");
        org.junit.Assert.assertNull(str13);
// flaky "25) test0565(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/1798570916818" + "'", str15, "/1798570916818");
    }

    @Test
    public void test0566() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0566");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "40) test0566(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570916840" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570916840");
// flaky "26) test0566(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570916840" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570916840");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0567() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0567");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str15 = versionedStore2.createVersion((long) (short) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "41) test0567(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "27) test0567(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0568() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0568");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup((-1));
    }

    @Test
    public void test0569() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0569");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "42) test0569(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "28) test0569(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0570() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0570");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup(0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0571() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0571");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "43) test0571(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "29) test0571(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "14) test0571(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570916948" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570916948");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0572() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0572");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570907373", false);
    }

    @Test
    public void test0573() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0573");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long4);
// flaky "44) test0573(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917156" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917156");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0574() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0574");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
// flaky "45) test0574(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "30) test0574(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "15) test0574(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570917172" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570917172");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0575() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0575");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570894979", false);
    }

    @Test
    public void test0576() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0576");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570894128", false);
        versionedStore2.deleteVersion(0L);
    }

    @Test
    public void test0577() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0577");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896836", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0578() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0578");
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
        java.lang.String str19 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "46) test0578(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917262" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917262");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertNull(str18);
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0579() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0579");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
// flaky "47) test0579(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570917332" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570917332");
    }

    @Test
    public void test0580() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0580");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 1);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1");
    }

    @Test
    public void test0581() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0581");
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
        java.lang.String str17 = versionedStore2.createVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570915310");
        org.junit.Assert.assertNotNull(longList3);
// flaky "48) test0581(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "31) test0581(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "16) test0581(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0582() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0582");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0583() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0583");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        versionedStore2.cleanup((int) (short) 10);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0584() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0584");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/32");
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "49) test0584(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "32) test0584(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "17) test0584(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570917451" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570917451");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0585() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0585");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883137", true);
    }

    @Test
    public void test0586() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0586");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        versionedStore2.cleanup(100);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) (short) 0);
        java.lang.String str17 = versionedStore2.createVersion((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "50) test0586(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "33) test0586(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "18) test0586(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570917505" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570917505");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
        org.junit.Assert.assertNull(long15);
// flaky "5) test0586(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0587() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0587");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "51) test0587(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917556" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917556");
        org.junit.Assert.assertNull(str11);
// flaky "34) test0587(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917556" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917556");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0588() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0588");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "52) test0588(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0589() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0589");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "53) test0589(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0590() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0590");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.deleteVersion((long) (short) 1);
// flaky "54) test0590(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570905893");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "35) test0590(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0591() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0591");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "55) test0591(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0592() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0592");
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
// flaky "56) test0592(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        java.lang.String str20 = versionedStore2.mostRecentVersionPath(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "36) test0592(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "19) test0592(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str18);
        org.junit.Assert.assertNull(str20);
    }

    @Test
    public void test0593() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0593");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 100);
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "57) test0593(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "37) test0593(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "20) test0593(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0594() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0594");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
// flaky "58) test0594(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNotNull(longList5);
// flaky "38) test0594(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0595() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0595");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.createVersion(1L);
        java.lang.String str14 = versionedStore2.versionPath(52L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "59) test0595(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "39) test0595(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "21) test0595(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/52");
    }

    @Test
    public void test0596() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0596");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "60) test0596(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917755" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570917755");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0597() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0597");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570913703", true);
    }

    @Test
    public void test0598() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0598");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570885732");
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0599() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0599");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570894128", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0600() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0600");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "61) test0600(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "40) test0600(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570917870" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570917870");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
    }

    @Test
    public void test0601() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0601");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570893472", true);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "62) test0601(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570893472/1798570917905" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570893472/1798570917905");
    }

    @Test
    public void test0602() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0602");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0603() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0603");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "63) test0603(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0604() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0604");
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
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.String str19 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test0604(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "41) test0604(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "22) test0604(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918033" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570918033");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "6) test0604(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(str16);
// flaky "2) test0604(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0605() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0605");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570904558", true);
    }

    @Test
    public void test0606() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0606");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.deleteVersion((long) (short) 100);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570917451");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0607() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0607");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0608() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0608");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) -1);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0609() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0609");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion();
        versionedStore2.cleanup(10);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "65) test0609(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "42) test0609(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918122" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570918122");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0610() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0610");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.versionPath((long) (short) -1);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNotNull(longList13);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test0611() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0611");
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
        java.lang.String str16 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "66) test0611(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "43) test0611(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str13);
// flaky "23) test0611(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918231" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570918231");
// flaky "7) test0611(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0612() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0612");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        versionedStore2.deleteVersion(10L);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0613() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0613");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str17 = versionedStore2.createVersion((-1L));
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test0614() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0614");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570907014", true);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570908960");
    }

    @Test
    public void test0615() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0615");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.deleteVersion((long) (short) 1);
// flaky "67) test0615(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918343" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570918343");
// flaky "44) test0615(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0616() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0616");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
// flaky "68) test0616(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0617() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0617");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570889387");
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "69) test0617(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918381" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918381");
        org.junit.Assert.assertNull(long12);
// flaky "45) test0617(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918381" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918381");
    }

    @Test
    public void test0618() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0618");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) 10);
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/10");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0619() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0619");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str5 = versionedStore2.versionPath(100L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1" + "'", str3, "/1");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/1/100" + "'", str5, "/1/100");
    }

    @Test
    public void test0620() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0620");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 1);
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "70) test0620(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test0621() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0621");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) 'a');
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880444/0");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: Permission denied");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0622() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0622");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570904220", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test0623() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0623");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/0", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) 'a');
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test0624() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0624");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0625() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0625");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884168");
        java.lang.String str9 = versionedStore2.versionPath(0L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/0" + "'", str9, "/0");
    }

    @Test
    public void test0626() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0626");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "71) test0626(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570906597");
// flaky "46) test0626(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918598" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570918598");
    }

    @Test
    public void test0627() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0627");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
// flaky "72) test0627(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798570918615" + "'", str3, "/1798570918615");
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0628() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0628");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "73) test0628(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570918632" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570918632");
    }

    @Test
    public void test0629() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0629");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str5 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680");
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0630() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0630");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList13 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "74) test0630(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918683" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918683");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "47) test0630(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918683" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918683");
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test0631() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0631");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 10);
        versionedStore2.cleanup(0);
        java.lang.String str15 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "75) test0631(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "48) test0631(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918702" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570918702");
// flaky "24) test0631(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "8) test0631(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "3) test0631(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918702" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570918702");
    }

    @Test
    public void test0632() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0632");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884585", true);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (short) 0);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0633() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0633");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.deleteVersion((long) (byte) -1);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0634() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0634");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "76) test0634(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0635() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0635");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.createVersion();
        java.lang.String str12 = versionedStore2.versionPath((long) (-1));
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "77) test0635(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918829" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918829");
// flaky "49) test0635(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918829" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570918829");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test0636() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0636");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) '#');
        versionedStore2.cleanup();
        versionedStore2.cleanup(100);
        java.lang.String str15 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "78) test0636(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "50) test0636(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0637() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0637");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570898255", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath(52L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0638() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0638");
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
        java.lang.String str22 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "79) test0638(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "51) test0638(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "25) test0638(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570918882" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570918882");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "9) test0638(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "4) test0638(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str21);
        org.junit.Assert.assertEquals("'" + str22 + "' != '" + "hi!" + "'", str22, "hi!");
    }

    @Test
    public void test0639() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0639");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0640() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0640");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896379", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0641() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0641");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion(52L);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0642() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0642");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.Class<?> wildcardClass6 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1" + "'", str3, "/1");
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0643() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0643");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "80) test0643(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "52) test0643(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "26) test0643(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919037" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570919037");
        org.junit.Assert.assertNotNull(longList9);
// flaky "10) test0643(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919037" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570919037");
    }

    @Test
    public void test0644() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0644");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        versionedStore2.deleteVersion((long) 0);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0645() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0645");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.createVersion((long) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "81) test0645(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long10);
// flaky "53) test0645(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919077" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1798570919077");
// flaky "27) test0645(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919077" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570919077");
// flaky "11) test0645(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0646() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0646");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "82) test0646(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "54) test0646(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "28) test0646(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919098" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570919098");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0647() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0647");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "83) test0647(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "55) test0647(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919118" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570919118");
// flaky "29) test0647(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919118" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570919118");
    }

    @Test
    public void test0648() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0648");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion(0L);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(100);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "84) test0648(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919199" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919199");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0649() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0649");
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
        java.lang.String str18 = versionedStore2.createVersion();
        java.lang.Long long19 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "85) test0649(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList16);
// flaky "56) test0649(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220");
// flaky "30) test0649(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919220");
        org.junit.Assert.assertNull(long19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0650() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0650");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        versionedStore2.deleteVersion(10L);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "86) test0650(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
    }

    @Test
    public void test0651() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0651");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570901273", true);
    }

    @Test
    public void test0652() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0652");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/1798570895495");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0653() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0653");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "87) test0653(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "57) test0653(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919382" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570919382");
    }

    @Test
    public void test0654() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0654");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.versionPath((long) (short) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/0" + "'", str10, "/0");
    }

    @Test
    public void test0655() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0655");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "88) test0655(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0656() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0656");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion((long) 10);
        java.lang.String str18 = versionedStore2.mostRecentVersionPath(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "89) test0656(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "58) test0656(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test0657() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0657");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570907554", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570914602");
    }

    @Test
    public void test0658() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0658");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion((-1L));
        java.lang.Class<?> wildcardClass9 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test0658(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0659() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0659");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "91) test0659(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0660() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0660");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) 100);
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "92) test0660(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "59) test0660(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0661() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0661");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.createVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "93) test0661(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
// flaky "60) test0661(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/32");
    }

    @Test
    public void test0662() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0662");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.versionPath((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test0663() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0663");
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
        java.lang.Long long16 = versionedStore2.mostRecentVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "94) test0663(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "61) test0663(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str13);
// flaky "31) test0663(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919678" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1798570919678");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0664() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0664");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570886453", true);
    }

    @Test
    public void test0665() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0665");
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
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "95) test0665(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "62) test0665(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "32) test0665(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919757" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570919757");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "12) test0665(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "5) test0665(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0666() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0666");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895830");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570900802");
        org.junit.Assert.assertNotNull(longList7);
    }

    @Test
    public void test0667() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0667");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570918598");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "96) test0667(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919803" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919803");
    }

    @Test
    public void test0668() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0668");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.versionPath((long) 10);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) ' ');
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "97) test0668(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919822" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570919822");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0669() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0669");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.String str9 = versionedStore2.versionPath((long) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.deleteVersion((long) (short) 1);
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "98) test0669(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(longList14);
    }

    @Test
    public void test0670() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0670");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "99) test0670(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0671() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0671");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str16 = versionedStore2.mostRecentVersionPath(0L);
// flaky "100) test0671(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570899850");
        versionedStore2.cleanup((int) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "63) test0671(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "33) test0671(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "13) test0671(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570919882" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570919882");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0672() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0672");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570879316", true);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0673() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0673");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str15 = versionedStore2.versionPath((-1L));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
// flaky "101) test0673(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0674() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0674");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570904343", true);
    }

    @Test
    public void test0675() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0675");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.createVersion((long) 0);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/0" + "'", str11, "/0");
    }

    @Test
    public void test0676() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0676");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100", true);
        java.lang.String str3 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
    }

    @Test
    public void test0677() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0677");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass4 = longList3.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0678() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0678");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0679() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0679");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0680() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0680");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
// flaky "102) test0680(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570897662");
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "64) test0680(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "34) test0680(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920129" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570920129");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test0681() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0681");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "103) test0681(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath(0L);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.createVersion();
        java.lang.String str19 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str21 = versionedStore2.createVersion((long) (short) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "65) test0681(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "35) test0681(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNotNull(longList16);
// flaky "14) test0681(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920150" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/1798570920150");
        org.junit.Assert.assertNull(str19);
// flaky "6) test0681(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str21, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0682() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0682");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896608", true);
    }

    @Test
    public void test0683() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0683");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570901726", true);
        java.lang.String str4 = versionedStore2.versionPath(1798570883137L);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570901726/1798570883137" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570901726/1798570883137");
    }

    @Test
    public void test0684() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0684");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0685() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0685");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass13 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "104) test0685(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "66) test0685(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "36) test0685(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920268" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570920268");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0686() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0686");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) 10);
        versionedStore2.cleanup(10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "105) test0686(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "67) test0686(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "37) test0686(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920305" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570920305");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "15) test0686(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "7) test0686(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920306" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570920306");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0687() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0687");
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
        java.lang.String str18 = versionedStore2.createVersion();
        java.lang.String str20 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "106) test0687(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "68) test0687(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "38) test0687(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920344" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570920344");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "16) test0687(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "8) test0687(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920344" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/1798570920344");
        org.junit.Assert.assertNull(str20);
    }

    @Test
    public void test0688() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0688");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str12 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(str10);
// flaky "107) test0688(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0689() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0689");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570900339");
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0690() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0690");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "108) test0690(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test0691() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0691");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 0);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.Long long15 = versionedStore2.mostRecentVersion((long) '4');
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0692() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0692");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570913140", false);
    }

    @Test
    public void test0693() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0693");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (short) 100);
        java.lang.Long long10 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0694() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0694");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str9 = versionedStore2.versionPath((long) ' ');
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0695() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0695");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0696() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0696");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.createVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570887255");
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/-1" + "'", str7, "/-1");
    }

    @Test
    public void test0697() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0697");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0698() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0698");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
// flaky "109) test0698(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920629" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920629");
    }

    @Test
    public void test0699() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0699");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680", false);
        java.lang.String str4 = versionedStore2.versionPath((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/32");
// flaky "110) test0699(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/1798570920647" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/1798570920647");
    }

    @Test
    public void test0700() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0700");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "111) test0700(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertTrue("'" + long4 + "' != '" + 1798570894071L + "'", long4 == 1798570894071L);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0701() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0701");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((-1L));
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "112) test0701(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "69) test0701(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0702() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0702");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion(0L);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "113) test0702(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920780" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920780");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
    }

    @Test
    public void test0703() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0703");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (byte) 100);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long13 = versionedStore2.mostRecentVersion(1798570894071L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0704() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0704");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 10);
        java.lang.String str13 = versionedStore2.createVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "114) test0704(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "70) test0704(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "39) test0704(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0705() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0705");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup();
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        java.lang.String str16 = versionedStore2.versionPath(10L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "115) test0705(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
// flaky "71) test0705(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0706() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0706");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.versionPath((long) ' ');
        versionedStore2.deleteVersion((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
// flaky "116) test0706(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/32");
    }

    @Test
    public void test0707() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0707");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.cleanup(1);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
// flaky "117) test0707(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920919" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920919");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "72) test0707(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920919" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570920919");
    }

    @Test
    public void test0708() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0708");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 100);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 10);
        versionedStore2.cleanup(0);
        java.lang.String str16 = versionedStore2.versionPath((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "118) test0708(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "73) test0708(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920937" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570920937");
// flaky "40) test0708(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "17) test0708(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "9) test0708(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0709() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0709");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.String str6 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (byte) -1);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/100" + "'", str6, "/100");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0710() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0710");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
// flaky "119) test0710(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884168");
        org.junit.Assert.assertNotNull(longList3);
// flaky "74) test0710(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "41) test0710(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "18) test0710(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570920993" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570920993");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "10) test0710(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0711() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0711");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) -1);
        versionedStore2.deleteVersion((long) 'a');
        org.junit.Assert.assertNotNull(longList3);
// flaky "120) test0711(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "75) test0711(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0712() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0712");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898792");
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(longList14);
    }

    @Test
    public void test0713() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0713");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str15 = versionedStore2.versionPath((long) '4');
        java.lang.Long long17 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str19 = versionedStore2.createVersion(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "121) test0713(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "76) test0713(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "42) test0713(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
// flaky "19) test0713(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/52");
        org.junit.Assert.assertNull(long17);
// flaky "11) test0713(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0714() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0714");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNull(long12);
// flaky "122) test0714(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570921076" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570921076");
    }

    @Test
    public void test0715() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0715");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        versionedStore2.cleanup((int) ' ');
        java.lang.String str16 = versionedStore2.createVersion(1L);
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
// flaky "123) test0715(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884471");
        java.lang.String str21 = versionedStore2.versionPath((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "77) test0715(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "43) test0715(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(str17);
// flaky "20) test0715(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str21 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str21, "/tmp/randoop/VersionedStore_C1/hi!/32");
    }

    @Test
    public void test0716() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0716");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str14 = versionedStore2.createVersion((long) 'a');
// flaky "124) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.Long long17 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "78) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "44) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "21) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921151" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570921151");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "12) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
// flaky "1) test0716(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0717() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0717");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570908241", true);
    }

    @Test
    public void test0718() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0718");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 10);
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        java.lang.String str15 = versionedStore2.getRoot();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "125) test0718(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "hi!" + "'", str15, "hi!");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0719() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0719");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        java.lang.String str9 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.String str11 = versionedStore2.versionPath((long) (short) 0);
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.deleteVersion(0L);
        java.lang.String str17 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "126) test0719(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "79) test0719(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "45) test0719(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0720() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0720");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.versionPath(100L);
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "127) test0720(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570921265" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570921265");
    }

    @Test
    public void test0721() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0721");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0722() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0722");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570914226");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0723() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0723");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.Long long11 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) '#');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "128) test0723(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570921352" + "'", str6, "/1798570921352");
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0724() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0724");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str10 = versionedStore2.versionPath((long) ' ');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        versionedStore2.deleteVersion((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(str8);
// flaky "129) test0724(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0725() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0725");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.deleteVersion((long) 'a');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.failVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0726() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0726");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "130) test0726(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409");
// flaky "80) test0726(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409");
// flaky "46) test0726(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570921409");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0727() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0727");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/10");
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) -1);
        java.lang.String str12 = versionedStore2.createVersion();
        versionedStore2.failVersion("/1798570905103");
        org.junit.Assert.assertNotNull(longList3);
// flaky "131) test0727(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "81) test0727(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long11);
// flaky "47) test0727(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921449" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570921449");
    }

    @Test
    public void test0728() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0728");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str10 = versionedStore2.createVersion((long) 'a');
        versionedStore2.deleteVersion((long) (-1));
// flaky "132) test0728(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921487" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570921487");
// flaky "82) test0728(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str8);
// flaky "48) test0728(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/97");
    }

    @Test
    public void test0729() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0729");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895831");
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) 1);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0730() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0730");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        java.lang.String str15 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "133) test0730(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "83) test0730(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
// flaky "49) test0730(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921560" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570921560");
    }

    @Test
    public void test0731() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0731");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570917451");
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0732() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0732");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0733() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0733");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895371");
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        java.lang.String str15 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        org.junit.Assert.assertNotNull(longList3);
// flaky "134) test0733(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "hi!" + "'", str15, "hi!");
    }

    @Test
    public void test0734() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0734");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570898813", false);
    }

    @Test
    public void test0735() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0735");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/32");
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896711");
// flaky "135) test0735(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570904750");
        org.junit.Assert.assertNotNull(longList3);
// flaky "84) test0735(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "50) test0735(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "22) test0735(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921688" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570921688");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(longList14);
    }

    @Test
    public void test0736() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0736");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "136) test0736(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "85) test0736(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921759" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570921759");
    }

    @Test
    public void test0737() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0737");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "137) test0737(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "86) test0737(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "51) test0737(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570921776" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570921776");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "23) test0737(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0738() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0738");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570899354");
        java.lang.String str9 = versionedStore2.versionPath((long) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
// flaky "138) test0738(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0739() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0739");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880822", true);
        versionedStore2.deleteVersion((long) (byte) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath(1798570894071L);
        org.junit.Assert.assertNull(str6);
    }

    @Test
    public void test0740() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0740");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570883680/32");
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "139) test0740(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "87) test0740(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0741() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0741");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 0);
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0742() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0742");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570913388", true);
    }

    @Test
    public void test0743() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0743");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (-1));
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (-1));
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0744() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0744");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str14 = versionedStore2.versionPath((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "140) test0744(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "88) test0744(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
// flaky "52) test0744(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0745() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0745");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "141) test0745(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
    }

    @Test
    public void test0746() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0746");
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
        java.lang.String str16 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "142) test0746(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "89) test0746(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "53) test0746(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922003" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922003");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "24) test0746(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0747() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0747");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str14 = versionedStore2.createVersion((long) 'a');
// flaky "143) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "54) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "25) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922021" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922021");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "13) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
// flaky "2) test0747(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0748() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0748");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0749() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0749");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "144) test0749(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922073" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922073");
        org.junit.Assert.assertNull(long12);
// flaky "91) test0749(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922073" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922073");
    }

    @Test
    public void test0750() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0750");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880444");
        java.lang.String str14 = versionedStore2.versionPath((long) (byte) -1);
        java.lang.String str16 = versionedStore2.versionPath((long) 0);
        versionedStore2.cleanup((int) (byte) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "145) test0750(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "92) test0750(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "55) test0750(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0751() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0751");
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
// flaky "146) test0751(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
// flaky "93) test0751(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570912596");
        java.lang.String str22 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.deleteVersion((long) ' ');
        org.junit.Assert.assertNotNull(longList3);
// flaky "56) test0751(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "26) test0751(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str18);
// flaky "14) test0751(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str22 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str22, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0752() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0752");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/32");
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
// flaky "147) test0752(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570885370");
        java.util.List<java.lang.Long> longList17 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "94) test0752(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "57) test0752(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "27) test0752(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922125" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922125");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertNotNull(longList17);
    }

    @Test
    public void test0753() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0753");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (short) 100);
        versionedStore2.succeedVersion("/1798570883996");
        versionedStore2.cleanup();
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "148) test0753(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922144" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922144");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "95) test0753(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922144" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922144");
    }

    @Test
    public void test0754() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0754");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", true);
        versionedStore2.cleanup(0);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0755() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0755");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880444");
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0756() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0756");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884908", true);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "149) test0756(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570884908/1798570922217" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570884908/1798570922217");
    }

    @Test
    public void test0757() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0757");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886758");
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 100);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test0758() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0758");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 10);
        versionedStore2.deleteVersion(10L);
        versionedStore2.deleteVersion(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "150) test0758(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "96) test0758(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "58) test0758(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922286" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922286");
        org.junit.Assert.assertNotNull(longList9);
// flaky "28) test0758(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0759() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0759");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570898255", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str4 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "151) test0759(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570898255/1798570922304" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570898255/1798570922304");
    }

    @Test
    public void test0760() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0760");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion((long) (byte) 10);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/10" + "'", str8, "/10");
    }

    @Test
    public void test0761() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0761");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "152) test0761(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long10);
// flaky "97) test0761(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0762() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0762");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.createVersion();
        versionedStore2.cleanup((int) (byte) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/10/10");
        org.junit.Assert.assertNotNull(longList3);
// flaky "153) test0762(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "98) test0762(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "59) test0762(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922375" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922375");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str12);
// flaky "29) test0762(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922375" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570922375");
    }

    @Test
    public void test0763() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0763");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570884168", false);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0764() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0764");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884960");
// flaky "154) test0764(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570892876");
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
// flaky "99) test0764(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570918882");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0765() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0765");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896379", false);
        java.lang.String str4 = versionedStore2.createVersion((long) 10);
        versionedStore2.deleteVersion(100L);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570896379/10" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570896379/10");
    }

    @Test
    public void test0766() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0766");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        java.lang.String str12 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNotNull(longList10);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test0767() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0767");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
        versionedStore2.cleanup((int) (short) 100);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "155) test0767(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "100) test0767(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "60) test0767(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922466" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570922466");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0768() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0768");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/32", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0769() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0769");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "156) test0769(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0770() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0770");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/0", false);
        java.lang.String str4 = versionedStore2.createVersion((long) (byte) 0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570915288");
            org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0/0/0");
    }

    @Test
    public void test0771() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0771");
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
// flaky "157) test0771(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570900280");
        versionedStore2.cleanup((int) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
// flaky "101) test0771(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "61) test0771(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNotNull(longList13);
    }

    @Test
    public void test0772() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0772");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "158) test0772(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.createVersion((long) 1);
        java.lang.String str20 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "102) test0772(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
// flaky "62) test0772(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1");
// flaky "30) test0772(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922561" + "'", str20, "/tmp/randoop/VersionedStore_C1/hi!/1798570922561");
    }

    @Test
    public void test0773() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0773");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
// flaky "159) test0773(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922580" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570922580");
// flaky "103) test0773(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "63) test0773(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0774() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0774");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "160) test0774(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0775() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0775");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str10 = versionedStore2.versionPath((long) ' ');
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) ' ');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(str8);
// flaky "161) test0775(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0776() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0776");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 0);
        versionedStore2.cleanup((int) ' ');
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "162) test0776(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "104) test0776(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922651" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570922651");
    }

    @Test
    public void test0777() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0777");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(0L);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "163) test0777(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922670" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922670");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0778() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0778");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        org.junit.Assert.assertNotNull(longList3);
// flaky "164) test0778(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0779() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0779");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str14 = versionedStore2.createVersion((long) (short) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "165) test0779(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "105) test0779(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570922721" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570922721");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
// flaky "64) test0779(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0780() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0780");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/100" + "'", str7, "/100");
    }

    @Test
    public void test0781() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0781");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "166) test0781(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "106) test0781(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test0782() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0782");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "167) test0782(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (short) 1);
        java.lang.String str20 = versionedStore2.versionPath(52L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "107) test0782(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
// flaky "65) test0782(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str20 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str20, "/tmp/randoop/VersionedStore_C1/hi!/52");
    }

    @Test
    public void test0783() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0783");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.String str5 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "" + "'", str5, "");
    }

    @Test
    public void test0784() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0784");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "168) test0784(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922829" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570922829");
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0785() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0785");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) -1);
// flaky "169) test0785(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0786() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0786");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "170) test0786(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        versionedStore2.cleanup((int) (short) 1);
        versionedStore2.cleanup((int) (short) 10);
        java.lang.String str16 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
// flaky "108) test0786(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "66) test0786(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "hi!" + "'", str16, "hi!");
    }

    @Test
    public void test0787() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0787");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 100);
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "171) test0787(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "109) test0787(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0788() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0788");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884057");
        java.lang.String str7 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (byte) 0);
        org.junit.Assert.assertNull(long4);
// flaky "172) test0788(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/1798570922954" + "'", str7, "/1798570922954");
    }

    @Test
    public void test0789() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0789");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884960");
        versionedStore2.deleteVersion(10L);
        java.lang.Long long11 = versionedStore2.mostRecentVersion(10L);
        versionedStore2.cleanup((int) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0790() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0790");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) (short) 0);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) ' ');
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0791() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0791");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.String str9 = versionedStore2.createVersion(1L);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
// flaky "173) test0791(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0792() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0792");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.Long long14 = versionedStore2.mostRecentVersion(1L);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
// flaky "174) test0792(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923040" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923040");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0793() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0793");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0794() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0794");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.failVersion("/1798570894040");
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0795() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0795");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570887768", false);
        versionedStore2.cleanup(100);
    }

    @Test
    public void test0796() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0796");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570879316", true);
        versionedStore2.cleanup();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570914680");
    }

    @Test
    public void test0797() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0797");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList15 = versionedStore2.getAllVersions();
        java.lang.String str17 = versionedStore2.mostRecentVersionPath((long) 0);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "175) test0797(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923142" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923142");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(longList15);
        org.junit.Assert.assertNull(str17);
    }

    @Test
    public void test0798() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0798");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570915466", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str3);
    }

    @Test
    public void test0799() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0799");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str4 = versionedStore2.versionPath(0L);
        java.lang.String str5 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass7 = longList6.getClass();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/0" + "'", str4, "/0");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "" + "'", str5, "");
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0800() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0800");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.versionPath((long) 0);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "176) test0800(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "110) test0800(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "67) test0800(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923194" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923194");
        org.junit.Assert.assertNull(long10);
// flaky "31) test0800(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0801() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0801");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "177) test0801(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0802() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0802");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.createVersion(100L);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) '4');
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "178) test0802(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570923228" + "'", str6, "/1798570923228");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/100" + "'", str8, "/100");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0803() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0803");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
// flaky "179) test0803(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923246" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923246");
// flaky "111) test0803(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923246" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923246");
    }

    @Test
    public void test0804() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0804");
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
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "180) test0804(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "112) test0804(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "68) test0804(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923262" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923262");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "32) test0804(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "15) test0804(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923262" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570923262");
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0805() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0805");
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
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "181) test0805(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "113) test0805(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "69) test0805(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923284" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923284");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "33) test0805(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "16) test0805(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0806() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0806");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "182) test0806(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str16 = versionedStore2.createVersion((long) (short) 100);
// flaky "114) test0806(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570900920");
        org.junit.Assert.assertNotNull(longList3);
// flaky "70) test0806(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
// flaky "34) test0806(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0807() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0807");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) (short) 100);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570880822");
        versionedStore2.deleteVersion((long) (short) 100);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570914264");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0808() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0808");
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
        versionedStore2.deleteVersion(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "183) test0808(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "115) test0808(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "71) test0808(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923334" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923334");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "35) test0808(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
    }

    @Test
    public void test0809() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0809");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570921317", false);
    }

    @Test
    public void test0810() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0810");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
// flaky "184) test0810(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570891035");
        java.lang.String str19 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.Class<?> wildcardClass20 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "116) test0810(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long15);
        org.junit.Assert.assertNull(str19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0811() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0811");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (short) 100);
        versionedStore2.failVersion("/1798570887858");
        java.lang.String str16 = versionedStore2.createVersion();
        versionedStore2.cleanup(0);
        java.lang.String str19 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "185) test0811(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923439" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923439");
        org.junit.Assert.assertNull(long13);
// flaky "117) test0811(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923439" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570923439");
        org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0812() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0812");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.lang.String str4 = versionedStore2.createVersion(100L);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1/100" + "'", str4, "/1/100");
    }

    @Test
    public void test0813() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0813");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
// flaky "186) test0813(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/1798570923510" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/1798570923510");
    }

    @Test
    public void test0814() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0814");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "187) test0814(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0815() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0815");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str12 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "188) test0815(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "118) test0815(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923543" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570923543");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "hi!" + "'", str12, "hi!");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
    }

    @Test
    public void test0816() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0816");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
// flaky "189) test0816(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0817() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0817");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894749");
        org.junit.Assert.assertNotNull(longList3);
// flaky "190) test0817(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "119) test0817(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0818() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0818");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "191) test0818(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "120) test0818(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0819() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0819");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.deleteVersion((long) 'a');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570913140");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570921776");
// flaky "192) test0819(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0820() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0820");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0821() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0821");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str14 = versionedStore2.createVersion((long) 'a');
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "193) test0821(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "121) test0821(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "72) test0821(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923665" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923665");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "36) test0821(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
// flaky "17) test0821(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0822() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0822");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/100" + "'", str7, "/100");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0823() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0823");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str7 = versionedStore2.createVersion((long) 10);
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/10" + "'", str7, "/10");
    }

    @Test
    public void test0824() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0824");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570901688", false);
    }

    @Test
    public void test0825() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0825");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 1);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str12 = versionedStore2.versionPath((long) 1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/1" + "'", str8, "/1");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/1" + "'", str12, "/1");
    }

    @Test
    public void test0826() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0826");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
// flaky "194) test0826(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/1798570897289");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        java.lang.String str15 = versionedStore2.versionPath((long) 10);
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "122) test0826(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "73) test0826(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertNull(str13);
// flaky "37) test0826(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0827() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0827");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "195) test0827(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str14 = versionedStore2.createVersion(0L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "123) test0827(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "74) test0827(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long12);
// flaky "38) test0827(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0828() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0828");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) (short) 1);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0829() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0829");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.failVersion("/1798570905103");
        java.lang.String str13 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(1L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "196) test0829(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "124) test0829(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "75) test0829(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923799" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570923799");
        org.junit.Assert.assertNull(long10);
// flaky "39) test0829(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923799" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570923799");
    }

    @Test
    public void test0830() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0830");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str8 = versionedStore2.versionPath((-1L));
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 100);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "197) test0830(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
    }

    @Test
    public void test0831() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0831");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1");
        java.lang.String str9 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "198) test0831(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "125) test0831(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570923854" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570923854");
    }

    @Test
    public void test0832() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0832");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570885370", false);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str5 = versionedStore2.createVersion();
// flaky "199) test0832(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1798570923872" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1798570923872");
    }

    @Test
    public void test0833() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0833");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.createVersion((long) ' ');
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0834() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0834");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) -1);
        java.lang.String str12 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str14 = versionedStore2.createVersion(1L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "200) test0834(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "126) test0834(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "76) test0834(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "40) test0834(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0835() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0835");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570885705", true);
        java.lang.Class<?> wildcardClass3 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0836() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0836");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800", true);
        java.lang.String str4 = versionedStore2.createVersion((long) (byte) -1);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/-1" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570893800/-1");
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0837() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0837");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (-1));
        java.lang.String str15 = versionedStore2.versionPath((long) '4');
        java.lang.Long long17 = versionedStore2.mostRecentVersion(0L);
        java.lang.String str18 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "201) test0837(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "127) test0837(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "77) test0837(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
// flaky "41) test0837(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/52");
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test0838() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0838");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (short) 0);
// flaky "202) test0838(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/1798570924006" + "'", str3, "/1798570924006");
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0839() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0839");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "203) test0839(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924038" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924038");
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0840() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0840");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570890133", false);
    }

    @Test
    public void test0841() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0841");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass12 = longList11.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0842() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0842");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570917035", false);
    }

    @Test
    public void test0843() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0843");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896836", true);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long3);
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0844() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0844");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion(0L);
        versionedStore2.cleanup((int) (short) 100);
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str14 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "204) test0844(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
// flaky "128) test0844(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "78) test0844(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0845() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0845");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.String str8 = versionedStore2.createVersion(0L);
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "205) test0845(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
// flaky "129) test0845(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0846() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0846");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str6 = versionedStore2.getRoot();
// flaky "206) test0846(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
// flaky "130) test0846(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924223" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570924223");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "hi!" + "'", str6, "hi!");
    }

    @Test
    public void test0847() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0847");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((-1L));
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0848() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0848");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion((long) '4');
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
// flaky "207) test0848(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924255" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570924255");
// flaky "131) test0848(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str7);
// flaky "79) test0848(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/52" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/52");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0849() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0849");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570885370", false);
        java.lang.String str4 = versionedStore2.versionPath(1L);
        java.lang.String str6 = versionedStore2.versionPath((long) 10);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/1");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570885370/10");
    }

    @Test
    public void test0850() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0850");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "208) test0850(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long17 = versionedStore2.mostRecentVersion(0L);
        java.lang.Class<?> wildcardClass18 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "132) test0850(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0851() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0851");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
// flaky "209) test0851(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570891844");
        java.lang.Class<?> wildcardClass17 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "133) test0851(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "80) test0851(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "42) test0851(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924320" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570924320");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "18) test0851(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0852() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0852");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570897662", false);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570922651");
        org.junit.Assert.assertNull(long3);
    }

    @Test
    public void test0853() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0853");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str6 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.versionPath((long) 'a');
        java.lang.String str10 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
// flaky "210) test0853(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924359" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570924359");
// flaky "134) test0853(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "81) test0853(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924359" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1798570924359");
    }

    @Test
    public void test0854() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0854");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570915466", true);
    }

    @Test
    public void test0855() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0855");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) '4');
        java.lang.String str10 = versionedStore2.createVersion((long) 10);
        java.lang.String str11 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1" + "'", str6, "/1");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/10" + "'", str10, "/10");
// flaky "211) test0855(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/1798570924412" + "'", str11, "/1798570924412");
    }

    @Test
    public void test0856() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0856");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894266");
        java.lang.Class<?> wildcardClass11 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "212) test0856(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0857() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0857");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.createVersion(0L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "" + "'", str13, "");
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/0" + "'", str15, "/0");
    }

    @Test
    public void test0858() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0858");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.createVersion((long) 100);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
// flaky "213) test0858(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924468" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924468");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test0859() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0859");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
    }

    @Test
    public void test0860() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0860");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/-1");
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0861() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0861");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570896379", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0862() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0862");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) '#');
        org.junit.Assert.assertNotNull(longList3);
// flaky "214) test0862(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "135) test0862(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "82) test0862(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924536" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570924536");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0863() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0863");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) 'a');
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "215) test0863(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "136) test0863(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924557" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/1798570924557");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0864() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0864");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895273");
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0865() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0865");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str7 = versionedStore2.createVersion();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
// flaky "216) test0865(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924611" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924611");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0866() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0866");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.deleteVersion((long) 'a');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570913140");
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570897723");
// flaky "217) test0866(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0867() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0867");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) 1);
        versionedStore2.cleanup();
// flaky "218) test0867(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570920129");
        org.junit.Assert.assertNotNull(longList3);
// flaky "137) test0867(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "83) test0867(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0868() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0868");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (byte) 10);
        java.lang.String str6 = versionedStore2.versionPath(1798570894071L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012/1798570894071" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012/1798570894071");
    }

    @Test
    public void test0869() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0869");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (byte) -1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570908087");
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0870() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0870");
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
        java.lang.String str19 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
// flaky "219) test0870(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long16);
// flaky "138) test0870(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str18 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str18, "/tmp/randoop/VersionedStore_C1/hi!/32");
// flaky "84) test0870(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924698" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/1798570924698");
    }

    @Test
    public void test0871() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0871");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 10);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Class<?> wildcardClass14 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0872() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0872");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570893021", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0873() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0873");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        versionedStore2.cleanup((-1));
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
    }

    @Test
    public void test0874() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0874");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Class<?> wildcardClass5 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0875() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0875");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", true);
        versionedStore2.cleanup(0);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) (byte) 1);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0876() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0876");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (short) 10);
        java.lang.Long long18 = versionedStore2.mostRecentVersion((-1L));
        org.junit.Assert.assertNotNull(longList3);
// flaky "220) test0876(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "139) test0876(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "85) test0876(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924843" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570924843");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "43) test0876(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0877() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0877");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570906533/1798570921468", true);
    }

    @Test
    public void test0878() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0878");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.createVersion(0L);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str15 = versionedStore2.versionPath((long) 0);
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "221) test0878(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924877" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570924877");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNotNull(longList11);
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0879() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0879");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570902349", false);
        java.lang.String str3 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570902349" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570902349");
    }

    @Test
    public void test0880() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0880");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1798570905103", false);
    }

    @Test
    public void test0881() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0881");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        versionedStore2.deleteVersion(10L);
        java.lang.Class<?> wildcardClass12 = versionedStore2.getClass();
        org.junit.Assert.assertNotNull(longList3);
// flaky "222) test0881(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "140) test0881(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570924949" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570924949");
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0882() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0882");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) 0);
        java.lang.String str10 = versionedStore2.versionPath((long) 1);
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (short) -1);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNotNull(longList5);
// flaky "223) test0882(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570924982" + "'", str6, "/1798570924982");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/1" + "'", str10, "/1");
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0883() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0883");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        versionedStore2.cleanup((int) (short) 0);
        versionedStore2.cleanup((int) (byte) 100);
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.deleteVersion((long) 1);
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "224) test0883(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0884() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0884");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.createVersion(10L);
        versionedStore2.cleanup();
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "225) test0884(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925039" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925039");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0885() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0885");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 1);
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/1");
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0886() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0886");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) 'a');
        java.lang.Long long10 = versionedStore2.mostRecentVersion(0L);
        java.lang.Long long12 = versionedStore2.mostRecentVersion(0L);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0887() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0887");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.String str10 = versionedStore2.versionPath(100L);
        java.lang.String str11 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.versionPath((long) (byte) 10);
        java.lang.String str14 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
// flaky "226) test0887(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925088" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925088");
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
// flaky "141) test0887(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925088" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925088");
    }

    @Test
    public void test0888() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0888");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(0);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570913940");
// flaky "227) test0888(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0889() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0889");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str15 = versionedStore2.createVersion((long) (short) 10);
// flaky "228) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570910463");
        org.junit.Assert.assertNotNull(longList3);
// flaky "142) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "86) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "44) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925127" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570925127");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "19) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "3) test0889(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0890() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0890");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.cleanup();
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str14 = versionedStore2.mostRecentVersionPath();
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((long) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "229) test0890(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "143) test0890(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "87) test0890(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925146" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570925146");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(long13);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str16);
    }

    @Test
    public void test0891() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0891");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        versionedStore2.cleanup((-1));
        java.lang.String str8 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.createVersion(10L);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
// flaky "230) test0891(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
    }

    @Test
    public void test0892() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0892");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570896525");
        java.util.List<java.lang.Long> longList10 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList10);
    }

    @Test
    public void test0893() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0893");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.deleteVersion(100L);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "" + "'", str7, "");
    }

    @Test
    public void test0894() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0894");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup((int) (byte) 0);
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.String str11 = versionedStore2.getRoot();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570920880");
// flaky "231) test0894(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0895() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0895");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/-1");
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0896() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0896");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895273");
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894128/1798570915416");
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0897() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0897");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) ' ');
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570884168");
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0898() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0898");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/-1");
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0899() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0899");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/10");
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (byte) -1);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str14 = versionedStore2.versionPath((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "232) test0899(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "144) test0899(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long11);
// flaky "88) test0899(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925345" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570925345");
// flaky "45) test0899(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0900() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0900");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570917997", false);
    }

    @Test
    public void test0901() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0901");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.String str10 = versionedStore2.createVersion((long) (short) 10);
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "233) test0901(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
// flaky "145) test0901(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNotNull(longList11);
// flaky "89) test0901(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
    }

    @Test
    public void test0902() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0902");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570894211", true);
    }

    @Test
    public void test0903() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0903");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (byte) 10);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
    }

    @Test
    public void test0904() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0904");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) -1);
        java.lang.String str8 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0905() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0905");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "234) test0905(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1L);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long16 = versionedStore2.mostRecentVersion();
        java.lang.Long long18 = versionedStore2.mostRecentVersion((long) (short) 1);
// flaky "146) test0905(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        java.lang.Long long22 = versionedStore2.mostRecentVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "90) test0905(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNull(str15);
        org.junit.Assert.assertNull(long16);
        org.junit.Assert.assertNull(long18);
        org.junit.Assert.assertNull(long22);
    }

    @Test
    public void test0906() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0906");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880137", false);
        java.lang.String str4 = versionedStore2.versionPath((long) '4');
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str9 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/52");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0907() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0907");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.failVersion("/1798570883996");
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList9);
    }

    @Test
    public void test0908() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0908");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) (short) 10);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (byte) 0);
        java.lang.Long long14 = versionedStore2.mostRecentVersion();
        java.lang.String str16 = versionedStore2.createVersion((long) (byte) 0);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "235) test0908(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925509" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570925509");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test0909() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0909");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "236) test0909(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570883137");
        java.lang.Long long12 = versionedStore2.mostRecentVersion();
        java.lang.String str13 = versionedStore2.getRoot();
        java.lang.String str15 = versionedStore2.createVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "147) test0909(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "91) test0909(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(long12);
        org.junit.Assert.assertEquals("'" + str13 + "' != '" + "hi!" + "'", str13, "hi!");
// flaky "46) test0909(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0910() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0910");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str9 = versionedStore2.mostRecentVersionPath();
// flaky "237) test0910(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/10/10");
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) (byte) -1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNull(str9);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0911() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0911");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/1", false);
        java.lang.String str4 = versionedStore2.versionPath(10L);
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/1/10" + "'", str4, "/1/10");
        org.junit.Assert.assertNotNull(longList5);
    }

    @Test
    public void test0912() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0912");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570889927", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0913() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0913");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        java.lang.Long long9 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.cleanup();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0914() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0914");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) (byte) 100);
        java.lang.String str6 = versionedStore2.getRoot();
// flaky "238) test0914(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570925622" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570925622");
        org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/100" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/100");
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909");
    }

    @Test
    public void test0915() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0915");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570897662", false);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        java.lang.String str4 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(long3);
// flaky "239) test0915(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570897662/1798570925639" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570897662/1798570925639");
    }

    @Test
    public void test0916() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0916");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList11 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) 100);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList11);
    }

    @Test
    public void test0917() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0917");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str6 = versionedStore2.createVersion((long) (byte) 1);
        java.lang.Long long8 = versionedStore2.mostRecentVersion((long) '4');
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1" + "'", str6, "/1");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0918() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0918");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str10 = versionedStore2.getRoot();
// flaky "240) test0918(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894071");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "148) test0918(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "hi!" + "'", str10, "hi!");
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0919() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0919");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
        java.lang.Long long16 = versionedStore2.mostRecentVersion((long) (short) 10);
// flaky "241) test0919(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570896012");
        org.junit.Assert.assertNotNull(longList3);
// flaky "149) test0919(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "92) test0919(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "47) test0919(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925745" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570925745");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "20) test0919(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(long16);
    }

    @Test
    public void test0920() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0920");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        versionedStore2.cleanup((-1));
        java.lang.String str14 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "hi!" + "'", str14, "hi!");
    }

    @Test
    public void test0921() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0921");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.getRoot();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) '4');
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test0922() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0922");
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
        java.lang.String str19 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertNull(str19);
    }

    @Test
    public void test0923() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0923");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.util.List<java.lang.Long> longList5 = versionedStore2.getAllVersions();
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 1);
// flaky "242) test0923(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNotNull(longList5);
        org.junit.Assert.assertNull(str7);
    }

    @Test
    public void test0924() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0924");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570897662", false);
        java.lang.Long long3 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(100L);
        java.lang.String str6 = versionedStore2.getRoot();
        org.junit.Assert.assertNull(long3);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570897662" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570897662");
    }

    @Test
    public void test0925() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0925");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) (short) 100);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0926() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0926");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570885624");
// flaky "243) test0926(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884390");
        java.lang.Long long13 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion(1L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "150) test0926(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0927() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0927");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570879316", true);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) 'a');
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0928() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0928");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 'a');
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "244) test0928(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "151) test0928(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0929() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0929");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup((int) (byte) 1);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.createVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNotNull(longList7);
// flaky "245) test0929(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/1798570925934" + "'", str8, "/1798570925934");
    }

    @Test
    public void test0930() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0930");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        versionedStore2.cleanup((-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570879146");
        java.lang.Long long11 = versionedStore2.mostRecentVersion(0L);
        java.lang.Long long13 = versionedStore2.mostRecentVersion((long) '#');
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long11);
        org.junit.Assert.assertNull(long13);
    }

    @Test
    public void test0931() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0931");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
// flaky "246) test0931(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570888416");
        java.lang.String str15 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList16 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNotNull(longList3);
// flaky "152) test0931(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "93) test0931(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "48) test0931(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925967" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570925967");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNotNull(longList12);
// flaky "21) test0931(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570925967" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/1798570925967");
        org.junit.Assert.assertNotNull(longList16);
    }

    @Test
    public void test0932() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0932");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "247) test0932(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0933() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0933");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570919382");
        versionedStore2.cleanup((int) '#');
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "248) test0933(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926051" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926051");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
    }

    @Test
    public void test0934() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0934");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.deleteVersion(1L);
        versionedStore2.cleanup();
    }

    @Test
    public void test0935() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0935");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
// flaky "249) test0935(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894644");
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "153) test0935(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "94) test0935(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926082" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570926082");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0936() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0936");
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
        versionedStore2.deleteVersion((long) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "250) test0936(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "154) test0936(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "95) test0936(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str14);
        org.junit.Assert.assertNotNull(longList15);
// flaky "49) test0936(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926099" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1798570926099");
        org.junit.Assert.assertNull(str19);
    }

    @Test
    public void test0937() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0937");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) 10);
        versionedStore2.cleanup();
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Class<?> wildcardClass8 = versionedStore2.getClass();
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0938() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0938");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570880444", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0939() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0939");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        versionedStore2.cleanup(0);
        versionedStore2.deleteVersion(100L);
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0940() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0940");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/100");
        java.lang.String str11 = versionedStore2.versionPath(100L);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570897581");
        org.junit.Assert.assertNotNull(longList3);
// flaky "251) test0940(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "155) test0940(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "96) test0940(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0941() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0941");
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
        java.lang.Long long15 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "252) test0941(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long9);
// flaky "156) test0941(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926220" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/1798570926220");
        org.junit.Assert.assertNull(long15);
    }

    @Test
    public void test0942() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0942");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.cleanup((int) (short) -1);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) (byte) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570880137/100");
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((long) (byte) 0);
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNull(long14);
    }

    @Test
    public void test0943() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0943");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        versionedStore2.deleteVersion(1L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(long9);
    }

    @Test
    public void test0944() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0944");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570909234", false);
    }

    @Test
    public void test0945() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0945");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test0946() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0946");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str4 = versionedStore2.mostRecentVersionPath();
// flaky "253) test0946(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570926299" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570926299");
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0947() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0947");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 10);
        java.lang.String str13 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        java.lang.String str15 = versionedStore2.mostRecentVersionPath((long) (-1));
        org.junit.Assert.assertNotNull(longList3);
// flaky "254) test0947(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "157) test0947(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertNull(str13);
        org.junit.Assert.assertNull(str15);
    }

    @Test
    public void test0948() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0948");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.createVersion((long) (byte) 0);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
        java.lang.String str14 = versionedStore2.createVersion((long) 'a');
        java.lang.String str16 = versionedStore2.mostRecentVersionPath((-1L));
        java.lang.String str17 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "255) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "158) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "97) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926346" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570926346");
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "50) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList12);
// flaky "22) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str14 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str14, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(str16);
// flaky "4) test0948(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926346" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/1798570926346");
    }

    @Test
    public void test0949() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0949");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        versionedStore2.deleteVersion((long) (short) 0);
        java.lang.String str8 = versionedStore2.versionPath((-1L));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895830");
        versionedStore2.cleanup((int) (byte) 10);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/-1" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/-1");
    }

    @Test
    public void test0950() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0950");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.Long long12 = versionedStore2.mostRecentVersion((long) (byte) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "256) test0950(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "159) test0950(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "98) test0950(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926380" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570926380");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(long12);
    }

    @Test
    public void test0951() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0951");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570901174", true);
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/32");
    }

    @Test
    public void test0952() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0952");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570920305", false);
    }

    @Test
    public void test0953() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0953");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str6 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion(100L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "257) test0953(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertNull(str8);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(long10);
// flaky "160) test0953(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0954() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0954");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str5 = versionedStore2.createVersion();
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        org.junit.Assert.assertNull(long4);
// flaky "258) test0954(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926443" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926443");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
        org.junit.Assert.assertNotNull(longList8);
    }

    @Test
    public void test0955() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0955");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0956() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0956");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570911645", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) (-1));
        org.junit.Assert.assertNull(str4);
    }

    @Test
    public void test0957() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0957");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.String str3 = versionedStore2.getRoot();
        java.lang.String str4 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "" + "'", str4, "");
    }

    @Test
    public void test0958() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0958");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.getRoot();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) 'a');
        versionedStore2.cleanup((int) (short) 0);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath((long) 0);
        java.lang.String str11 = versionedStore2.mostRecentVersionPath();
        java.lang.String str12 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "" + "'", str3, "");
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "" + "'", str12, "");
    }

    @Test
    public void test0959() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0959");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        versionedStore2.cleanup();
        java.lang.Long long5 = versionedStore2.mostRecentVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.lang.String str8 = versionedStore2.versionPath((long) (short) 100);
        java.lang.String str10 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath((long) (short) 1);
        org.junit.Assert.assertNull(long5);
// flaky "259) test0959(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/1798570926525" + "'", str6, "/1798570926525");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/100" + "'", str8, "/100");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0960() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0960");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        java.lang.String str6 = versionedStore2.createVersion((-1L));
        java.lang.String str7 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/32");
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 10);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "260) test0960(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "hi!" + "'", str7, "hi!");
        org.junit.Assert.assertNull(str11);
    }

    @Test
    public void test0961() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0961");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str7 = versionedStore2.versionPath((long) 100);
        versionedStore2.cleanup(100);
// flaky "261) test0961(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570897025");
// flaky "161) test0961(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926580" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570926580");
// flaky "99) test0961(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "51) test0961(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0962() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0962");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        java.lang.Long long7 = versionedStore2.mostRecentVersion(10L);
        java.util.List<java.lang.Long> longList8 = versionedStore2.getAllVersions();
        java.lang.String str10 = versionedStore2.createVersion((long) ' ');
        java.lang.String str12 = versionedStore2.createVersion((long) '4');
        versionedStore2.cleanup((int) (short) 100);
        java.lang.String str16 = versionedStore2.createVersion((long) 0);
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNotNull(longList8);
        org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/52" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/52");
        org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/0" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/0/0");
    }

    @Test
    public void test0963() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0963");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str4 = versionedStore2.createVersion((long) ' ');
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((-1));
// flaky "262) test0963(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/32" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/32");
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNotNull(longList6);
    }

    @Test
    public void test0964() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0964");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long11 = versionedStore2.mostRecentVersion();
        java.lang.String str12 = versionedStore2.createVersion();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertNull(str10);
        org.junit.Assert.assertNull(long11);
// flaky "263) test0964(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/1798570926647" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/10/1798570926647");
    }

    @Test
    public void test0965() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0965");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) ' ');
        java.lang.String str6 = versionedStore2.createVersion((long) ' ');
        java.lang.String str8 = versionedStore2.versionPath((long) (byte) 100);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/32" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/0/32");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/100");
    }

    @Test
    public void test0966() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0966");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570884803");
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.Class<?> wildcardClass10 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
        org.junit.Assert.assertNull(long8);
// flaky "264) test0966(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926679" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926679");
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0967() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0967");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        versionedStore2.cleanup();
        versionedStore2.deleteVersion((long) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570919882");
    }

    @Test
    public void test0968() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0968");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/10", true);
        java.lang.String str3 = versionedStore2.getRoot();
        versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/-1");
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.createVersion((long) (short) 100);
        versionedStore2.cleanup();
        java.lang.String str11 = versionedStore2.versionPath(0L);
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/10");
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/100" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/10/100");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/10/0");
        org.junit.Assert.assertNull(str12);
    }

    @Test
    public void test0969() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0969");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570915060");
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0970() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0970");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.String str6 = versionedStore2.mostRecentVersionPath((long) (byte) 0);
        java.lang.String str8 = versionedStore2.versionPath(10L);
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath(0L);
        java.lang.String str12 = versionedStore2.createVersion();
        java.lang.String str13 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str6);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/10" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/0/10");
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
// flaky "265) test0970(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str12 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926760" + "'", str12, "/tmp/randoop/VersionedStore_C1/hi!/0/1798570926760");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0971() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0971");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.lang.String str7 = versionedStore2.createVersion((long) (byte) 0);
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570894266");
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
// flaky "266) test0971(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
    }

    @Test
    public void test0972() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0972");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570915310", true);
    }

    @Test
    public void test0973() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0973");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        java.lang.String str4 = versionedStore2.mostRecentVersionPath((long) 10);
        java.lang.Long long5 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup(0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570898255/1798570922304");
        org.junit.Assert.assertNull(str4);
        org.junit.Assert.assertNull(long5);
    }

    @Test
    public void test0974() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0974");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", true);
        versionedStore2.cleanup();
        java.lang.String str4 = versionedStore2.getRoot();
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909");
    }

    @Test
    public void test0975() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0975");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570900645", true);
        java.lang.String str4 = versionedStore2.createVersion((long) 0);
        org.junit.Assert.assertEquals("'" + str4 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570900645/0" + "'", str4, "/tmp/randoop/VersionedStore_C1/hi!/1798570900645/0");
    }

    @Test
    public void test0976() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0976");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath((long) (short) -1);
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str10 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNotNull(longList3);
// flaky "267) test0976(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "162) test0976(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926911" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570926911");
        org.junit.Assert.assertNull(str10);
    }

    @Test
    public void test0977() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0977");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        versionedStore2.deleteVersion((long) (-1));
        versionedStore2.cleanup((int) (short) 1);
        java.lang.String str13 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "268) test0977(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(str8);
// flaky "163) test0977(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926928" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570926928");
    }

    @Test
    public void test0978() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0978");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList6 = versionedStore2.getAllVersions();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) (short) 1);
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNotNull(longList6);
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0979() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0979");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570885370", false);
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("/1798570924412");
// flaky "269) test0979(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":             org.junit.Assert.fail("Expected exception of type java.io.IOException; message: No such file or directory");
        } catch (java.io.IOException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0980() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0980");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/0/32");
        java.util.List<java.lang.Long> longList14 = versionedStore2.getAllVersions();
// flaky "270) test0980(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570885370");
        java.lang.String str17 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long18 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "164) test0980(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "100) test0980(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "52) test0980(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570926983" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570926983");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNotNull(longList14);
        org.junit.Assert.assertNull(str17);
        org.junit.Assert.assertNull(long18);
    }

    @Test
    public void test0981() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0981");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        versionedStore2.cleanup();
        java.lang.String str9 = versionedStore2.getRoot();
        java.lang.String str11 = versionedStore2.versionPath((long) 'a');
        java.lang.String str13 = versionedStore2.mostRecentVersionPath(1L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "271) test0981(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "165) test0981(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/97");
        org.junit.Assert.assertNull(str13);
    }

    @Test
    public void test0982() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0982");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        versionedStore2.deleteVersion((long) 100);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str13 = versionedStore2.createVersion((long) (byte) -1);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str16 = versionedStore2.createVersion();
        org.junit.Assert.assertNotNull(longList3);
// flaky "272) test0982(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "166) test0982(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "101) test0982(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927016" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927016");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
// flaky "53) test0982(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/-1");
// flaky "23) test0982(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str16 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927017" + "'", str16, "/tmp/randoop/VersionedStore_C1/hi!/1798570927017");
    }

    @Test
    public void test0983() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0983");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.deleteVersion((long) '4');
        java.lang.Long long6 = versionedStore2.mostRecentVersion((long) (byte) 0);
        java.lang.String str7 = versionedStore2.getRoot();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (byte) 100);
        versionedStore2.deleteVersion((long) 10);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath(1798570894071L);
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0984() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0984");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) (byte) 0);
        versionedStore2.cleanup();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.String str13 = versionedStore2.createVersion();
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "273) test0984(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "167) test0984(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "102) test0984(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927049" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927049");
        org.junit.Assert.assertNull(long10);
        org.junit.Assert.assertNull(str12);
// flaky "54) test0984(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str13 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927049" + "'", str13, "/tmp/randoop/VersionedStore_C1/hi!/1798570927049");
    }

    @Test
    public void test0985() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0985");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.String str10 = versionedStore2.createVersion(1L);
        java.lang.String str11 = versionedStore2.getRoot();
        java.lang.String str12 = versionedStore2.mostRecentVersionPath();
        java.lang.Long long14 = versionedStore2.mostRecentVersion((-1L));
        versionedStore2.deleteVersion((long) ' ');
        java.lang.String str18 = versionedStore2.mostRecentVersionPath(1798570883137L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "274) test0985(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long8);
// flaky "168) test0985(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str10 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str10, "/tmp/randoop/VersionedStore_C1/hi!/1");
        org.junit.Assert.assertEquals("'" + str11 + "' != '" + "hi!" + "'", str11, "hi!");
        org.junit.Assert.assertNull(str12);
        org.junit.Assert.assertNull(long14);
        org.junit.Assert.assertNull(str18);
    }

    @Test
    public void test0986() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0986");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0", false);
        versionedStore2.cleanup();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 10);
        java.lang.Long long7 = versionedStore2.mostRecentVersion((long) 0);
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(long7);
        org.junit.Assert.assertNull(str8);
    }

    @Test
    public void test0987() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0987");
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
        versionedStore2.cleanup(100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "275) test0987(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "169) test0987(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "103) test0987(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927104" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927104");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNotNull(longList12);
        org.junit.Assert.assertNotNull(longList13);
// flaky "55) test0987(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "24) test0987(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str19 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/-1" + "'", str19, "/tmp/randoop/VersionedStore_C1/hi!/-1");
        org.junit.Assert.assertNull(str21);
    }

    @Test
    public void test0988() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0988");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/0", false);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.lang.Class<?> wildcardClass4 = versionedStore2.getClass();
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0989() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0989");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup();
        java.lang.String str8 = versionedStore2.mostRecentVersionPath();
        java.lang.String str9 = versionedStore2.createVersion();
        java.lang.String str11 = versionedStore2.createVersion((long) (short) 0);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895785");
        java.lang.String str15 = versionedStore2.createVersion((long) 0);
        java.lang.Long long17 = versionedStore2.mostRecentVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "276) test0989(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(str8);
// flaky "170) test0989(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str9 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927139" + "'", str9, "/tmp/randoop/VersionedStore_C1/hi!/1798570927139");
// flaky "104) test0989(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "56) test0989(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str15 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str15, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long17);
    }

    @Test
    public void test0990() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0990");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
// flaky "277) test0990(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570895921");
        java.lang.String str17 = versionedStore2.createVersion((long) 100);
        org.junit.Assert.assertNotNull(longList3);
// flaky "171) test0990(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "105) test0990(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "57) test0990(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927156" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927156");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
// flaky "25) test0990(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/100");
    }

    @Test
    public void test0991() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0991");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", true);
        java.lang.String str3 = versionedStore2.mostRecentVersionPath();
        java.util.List<java.lang.Long> longList4 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath();
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNull(str3);
        org.junit.Assert.assertNotNull(longList4);
        org.junit.Assert.assertNull(str5);
    }

    @Test
    public void test0992() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0992");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("", false);
        java.lang.Long long4 = versionedStore2.mostRecentVersion((long) (-1));
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570889316");
        java.lang.Long long7 = versionedStore2.mostRecentVersion();
        org.junit.Assert.assertNull(long4);
        org.junit.Assert.assertNull(long7);
    }

    @Test
    public void test0993() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0993");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        versionedStore2.deleteVersion((long) (short) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570895371");
        versionedStore2.cleanup((int) (byte) -1);
        java.lang.String str14 = versionedStore2.mostRecentVersionPath((long) '#');
        versionedStore2.deleteVersion(52L);
        versionedStore2.deleteVersion(0L);
        org.junit.Assert.assertNotNull(longList3);
// flaky "278) test0993(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long6);
        org.junit.Assert.assertNull(str14);
    }

    @Test
    public void test0994() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0994");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.lang.String str3 = versionedStore2.createVersion();
        java.lang.String str5 = versionedStore2.createVersion((long) 10);
        java.lang.String str6 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList7 = versionedStore2.getAllVersions();
        java.lang.Long long8 = versionedStore2.mostRecentVersion();
        java.lang.Long long9 = versionedStore2.mostRecentVersion();
        java.lang.String str11 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.util.List<java.lang.Long> longList12 = versionedStore2.getAllVersions();
// flaky "279) test0994(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927227" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570927227");
// flaky "172) test0994(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/10" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/10");
// flaky "106) test0994(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str6 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927227" + "'", str6, "/tmp/randoop/VersionedStore_C1/hi!/1798570927227");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertNull(long8);
        org.junit.Assert.assertNull(long9);
        org.junit.Assert.assertNull(str11);
        org.junit.Assert.assertNotNull(longList12);
    }

    @Test
    public void test0995() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0995");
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
        java.lang.String str17 = versionedStore2.versionPath((long) (byte) 1);
        org.junit.Assert.assertNotNull(longList3);
// flaky "280) test0995(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNotNull(longList7);
        org.junit.Assert.assertEquals("'" + str9 + "' != '" + "hi!" + "'", str9, "hi!");
// flaky "173) test0995(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str11 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/97" + "'", str11, "/tmp/randoop/VersionedStore_C1/hi!/97");
// flaky "107) test0995(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str17 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1" + "'", str17, "/tmp/randoop/VersionedStore_C1/hi!/1");
    }

    @Test
    public void test0996() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0996");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        java.lang.String str7 = versionedStore2.versionPath((long) (byte) 100);
        java.lang.String str8 = versionedStore2.createVersion();
        java.util.List<java.lang.Long> longList9 = versionedStore2.getAllVersions();
        java.lang.Long long11 = versionedStore2.mostRecentVersion((long) 1);
        versionedStore2.failVersion("/tmp/randoop/VersionedStore_C1/hi!/1798570886453");
// flaky "281) test0996(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         versionedStore2.succeedVersion("/tmp/randoop/VersionedStore_C1/hi!/0/1798570895921");
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
// flaky "174) test0996(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
// flaky "108) test0996(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str7 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/100" + "'", str7, "/tmp/randoop/VersionedStore_C1/hi!/100");
// flaky "58) test0996(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str8 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570927268" + "'", str8, "/tmp/randoop/VersionedStore_C1/hi!/1798570927268");
        org.junit.Assert.assertNotNull(longList9);
        org.junit.Assert.assertNull(long11);
    }

    @Test
    public void test0997() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0997");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570902708", true);
        versionedStore2.cleanup();
    }

    @Test
    public void test0998() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0998");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/0/1798570900626", false);
    }

    @Test
    public void test0999() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test0999");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.createVersion((long) 0);
        versionedStore2.cleanup();
        versionedStore2.cleanup((int) (byte) 10);
        java.lang.Long long10 = versionedStore2.mostRecentVersion((long) 10);
        versionedStore2.cleanup((int) (short) 0);
        org.junit.Assert.assertNotNull(longList3);
// flaky "282) test0999(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str5 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/0" + "'", str5, "/tmp/randoop/VersionedStore_C1/hi!/0");
        org.junit.Assert.assertNull(long10);
    }

    @Test
    public void test1000() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw1.test1000");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("/tmp/randoop/VersionedStore_C1/hi!/1798570883909", true);
        java.lang.String str3 = versionedStore2.createVersion();
// flaky "283) test1000(org.apache.storm.utils.randoop.VersionedStoreRandoopRaw1)":         org.junit.Assert.assertEquals("'" + str3 + "' != '" + "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570927341" + "'", str3, "/tmp/randoop/VersionedStore_C1/hi!/1798570883909/1798570927341");
    }
}
