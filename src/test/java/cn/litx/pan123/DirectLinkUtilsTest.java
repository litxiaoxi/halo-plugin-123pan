package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class DirectLinkUtilsTest {

    private static final String LONG_URL = "https://1843810803.cdn.123clouddisk.com/1843810803/"
        + "%E8%87%AA%E7%94%A8%E7%A9%BA%E9%97%B4/CDN/%E4%B8%8A%E7%BD%91%E5%AF%BC%E8%88%AA/"
        + "%E8%83%8C%E6%99%AF%E5%9B%BE/1.jpg";

    @Test
    void buildsShortLinkFromApiDirectLink() {
        var shortLink = DirectLinkUtils.tryShortLink(LONG_URL, 21425633L);
        assertTrue(shortLink.isPresent());
        assertEquals("https://1843810803.cdn.123clouddisk.com/1843810803/21425633#",
            shortLink.get());
    }

    @Test
    void shortLinkRejectsNonStandardDirectLinks() {
        assertTrue(DirectLinkUtils.tryShortLink("https://example.com/1843810803/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(
            "http://1843810803.cdn.123clouddisk.com/1843810803/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(
            "https://1843810803.cdn.123clouddisk.com/999/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(
            "https://evil-cdn.123clouddisk.com/1843810803/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(LONG_URL, 0L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink("not a uri", 1L).isEmpty());
    }

    @Test
    void longLinkAppendsTrailingHashOnlyOnce() {
        assertEquals(LONG_URL + "#", DirectLinkUtils.longLink(LONG_URL));
        assertEquals(LONG_URL + "#", DirectLinkUtils.longLink(LONG_URL + "#"));
        assertEquals("", DirectLinkUtils.longLink("  "));
    }

    @Test
    void shortLinkRejectsMalformedHostUserInfoAndPort() {
        assertTrue(DirectLinkUtils.tryShortLink(
            "https://abc.cdn.123clouddisk.com/abc/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(
            "https://user:pass@1843810803.cdn.123clouddisk.com/1843810803/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(
            "https://1843810803.cdn.123clouddisk.com:8443/1843810803/a.jpg", 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink(null, 1L).isEmpty());
        assertTrue(DirectLinkUtils.tryShortLink("   ", 1L).isEmpty());
    }

    @Test
    void shortLinkHandlesPathWithoutTrailingSlash() {
        var shortLink = DirectLinkUtils.tryShortLink(
            "https://1843810803.cdn.123clouddisk.com/1843810803", 42L);
        assertTrue(shortLink.isPresent());
        assertEquals("https://1843810803.cdn.123clouddisk.com/1843810803/42#",
            shortLink.get());
    }

    @Test
    void longLinkHandlesNullEmptyAndMalformedUri() {
        org.junit.jupiter.api.Assertions.assertNull(DirectLinkUtils.longLink(null));
        assertEquals("", DirectLinkUtils.longLink(""));
        assertEquals("https://example.com/a b#", DirectLinkUtils.longLink("https://example.com/a b"));
        assertEquals("https://example.com/a.jpg#",
            DirectLinkUtils.longLink("  https://example.com/a.jpg  "));
    }
}