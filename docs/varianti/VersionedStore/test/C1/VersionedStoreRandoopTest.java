package org.apache.storm.utils.randoop;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

/**
 * Test generati da Randoop 4.3.4 e scelti tra tutti quelli prodotti. Ogni metodo è copiato senza modifiche
 * e conserva il nome che ha nell'output completo, in docs/randoop-raw.
 */
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class VersionedStoreRandoopTest {

    public static boolean debug = false;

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
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: hi! is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
    }

    @Test
    public void test0186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0186");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        versionedStore2.deleteVersion((long) (short) 1);
        java.lang.Long long6 = versionedStore2.mostRecentVersion();
        // The following exception was thrown during execution in test generation
        try {
            versionedStore2.succeedVersion("");
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message:  is not a valid version");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long6);
    }

    @Test
    public void test0347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0347");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.String str5 = versionedStore2.mostRecentVersionPath((long) (byte) 100);
        java.lang.String str7 = versionedStore2.mostRecentVersionPath((long) (short) 100);
        java.lang.String str8 = versionedStore2.getRoot();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(str5);
        org.junit.Assert.assertNull(str7);
        org.junit.Assert.assertEquals("'" + str8 + "' != '" + "hi!" + "'", str8, "hi!");
    }

    @Test
    public void test0402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "VersionedStoreRandoopRaw0.test0402");
        org.apache.storm.utils.VersionedStore versionedStore2 = new org.apache.storm.utils.VersionedStore("hi!", false);
        java.util.List<java.lang.Long> longList3 = versionedStore2.getAllVersions();
        java.lang.Long long4 = versionedStore2.mostRecentVersion();
        versionedStore2.failVersion("/1798570904183");
        versionedStore2.cleanup();
        org.junit.Assert.assertNotNull(longList3);
        org.junit.Assert.assertNull(long4);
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
}
