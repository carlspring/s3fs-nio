package org.carlspring.cloud.storage.s3fs.path;

import org.carlspring.cloud.storage.s3fs.S3FileSystem;
import org.carlspring.cloud.storage.s3fs.S3Path;
import org.carlspring.cloud.storage.s3fs.S3UnitTestBase;

import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.Path;
import java.util.Map;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;
import static org.carlspring.cloud.storage.s3fs.util.S3EndpointConstant.S3_GLOBAL_URI_TEST;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * toString() / toUri() / relativize() must preserve special characters in keys.
 *
 * @see <a href="https://github.com/carlspring/s3fs-nio/issues/1063">#1063</a>
 */
class PathEncodingTest
        extends S3UnitTestBase
{

    @BeforeEach
    public void setup()
    {
        s3fsProvider = getS3fsProvider();
        fileSystem = s3fsProvider.newFileSystem(S3_GLOBAL_URI_TEST, null);
    }

    @AfterEach
    public void tearDown()
    {
        s3fsProvider.close((S3FileSystem) fileSystem);
    }

    private S3Path forPath(String path)
    {
        return s3fsProvider.getFileSystem(S3_GLOBAL_URI_TEST).getPath(path);
    }

    @ParameterizedTest
    @ValueSource(strings = { "/bucket/a b.txt",
                             "/bucket/a#b",
                             "/bucket/a?b",
                             "/bucket/a%b",
                             "/bucket/a%20b",
                             "/bucket/a+b",
                             "/bucket/a[b]",
                             "/bucket/a&b=c",
                             "/bucket/a;b",
                             "/bucket/a@b",
                             "/bucket/a:b",
                             "/bucket/a!b",
                             "/bucket/a$b",
                             "/bucket/a'b",
                             "/bucket/a(b)",
                             "/bucket/a*b",
                             "/bucket/a,b",
                             "/bucket/a~b",
                             "/bucket/a\\b",
                             "/bucket/a\"b<c>d{e}f|g^h`i",
                             "/bucket/für/ü.txt",
                             "/bucket/日本/語.txt",
                             "/bucket/emoji😀",
                             "/bucket/([fol! @#$%der])",
                             "/bucket/([fol! @#$%der])/",
                             "/bucket/dir with space/sub+dir/file #1?.txt",
                             "/bucket/dir/",
                             "/bucket/" })
    void absoluteRoundTrip(String raw)
    {
        S3Path path = forPath(raw);

        // toString is the raw (not encoded) path
        assertEquals(raw, path.toString());
        assertEquals(path, forPath(path.toString()));

        URI uri = path.toUri();
        assertEquals("s3", uri.getScheme());
        assertEquals(S3_GLOBAL_URI_TEST.getHost(), uri.getHost());
        assertNull(uri.getFragment(), "fragment in " + uri);
        assertNull(uri.getRawQuery(), "query in " + uri);
        assertEquals(raw, uri.getPath());
        assertEquals(uri, URI.create(uri.toString()));

        assertEquals(path, s3fsProvider.getPath(uri));
    }

    @ParameterizedTest
    @ValueSource(strings = { "a b.txt",
                             "a#b",
                             "a?b",
                             "a%b",
                             "a+b",
                             "a:b",
                             "dir/a:b",
                             "a@b",
                             "([fol! @#$%der])",
                             "für/日本.txt",
                             "dir/" })
    void relativeRoundTrip(String raw)
    {
        S3Path path = forPath(raw);

        assertEquals(raw, path.toString());
        assertEquals(path, forPath(path.toString()));

        URI uri = path.toUri();
        assertFalse(uri.isAbsolute(), "should be relative: " + uri);
        assertNull(uri.getFragment(), "fragment in " + uri);
        assertNull(uri.getRawQuery(), "query in " + uri);
        assertEquals(raw, uri.getPath());
        assertEquals(path, forPath(uri.getPath()));
    }

    @Test
    void toUriEncoding()
    {
        assertEquals(S3_GLOBAL_URI_TEST + "bucket/a%20b%23c%3Fd%25e%2Bf",
                     forPath("/bucket/a b#c?d%e+f").toUri().toString());
        assertEquals(S3_GLOBAL_URI_TEST + "bucket/f%C3%BCr/a-b_c.d~e",
                     forPath("/bucket/für/a-b_c.d~e").toUri().toString());
        assertEquals(URI.create("a%20b/c%2Bd"), forPath("a b/c+d").toUri());
    }

    @Test
    void toUriRoundTripWithCredentials()
    {
        Map<String, String> envs = ImmutableMap.<String, String>builder().put(ACCESS_KEY, "access")
                                                                         .put(SECRET_KEY, "secret")
                                                                         .build();

        FileSystem fs = s3fsProvider.newFileSystem(S3_GLOBAL_URI_TEST, envs);

        Path path = fs.getPath("/bucket/user@example.com/a b+c#d");
        URI uri = path.toUri();

        assertEquals("access", uri.getUserInfo());
        assertEquals(path, s3fsProvider.getPath(uri));
    }

    @Test
    void toStringNotEncoded()
    {
        assertEquals("/bucket/a b.txt", forPath("/bucket/a b.txt").toString());
        assertEquals("/bucket/a%20b.txt", forPath("/bucket/a%20b.txt").toString());
        assertEquals("a b/c#d", forPath("a b/c#d").toString());
        assertEquals("/bucket/dir/a b", forPath("/bucket").resolve("dir/a b").toString());
    }

    @Test
    void relativizeKeepsCharacters()
    {
        assertEquals(forPath("a+b"), forPath("/bucket/x").relativize(forPath("/bucket/x/a+b")));
        assertEquals("a+b", forPath("/bucket/x").relativize(forPath("/bucket/x/a+b")).toString());
        assertEquals(forPath("a%20b"), forPath("/bucket/x").relativize(forPath("/bucket/x/a%20b")));
        assertEquals(forPath("a%b"), forPath("/bucket/x").relativize(forPath("/bucket/x/a%b")));
        assertEquals(forPath("a b/c d"), forPath("/bucket/x y").relativize(forPath("/bucket/x y/a b/c d")));
        assertEquals(forPath("([fol! @#$%der])/f#?"),
                     forPath("/bucket/").relativize(forPath("/bucket/([fol! @#$%der])/f#?")));
    }

    @Test
    void relativizeWithParent()
    {
        assertEquals(forPath("../b+c"), forPath("/bucket/x/a").relativize(forPath("/bucket/x/b+c")));
        assertEquals(forPath("../../y/z"), forPath("/bucket/x/a").relativize(forPath("/bucket/y/z")));
        assertEquals(forPath(".."), forPath("/bucket/x/a").relativize(forPath("/bucket/x")));
        assertEquals(forPath("../.."), forPath("/bucket/x/a").relativize(forPath("/bucket")));
        assertEquals(forPath("../../"), forPath("/bucket/x/a").relativize(forPath("/bucket/")));
        assertEquals(forPath("../b/"), forPath("/bucket/x/a/").relativize(forPath("/bucket/x/b/")));

        // relativize then resolve gives back the target
        S3Path base = forPath("/bucket/x/a b");
        S3Path target = forPath("/bucket/y+z/c%d");
        assertEquals(target, base.resolve(base.relativize(target)).normalize());
    }

    @Test
    void relativizeComparesWholeSegments()
    {
        assertEquals(forPath("../ab"), forPath("/bucket/a").relativize(forPath("/bucket/ab")));
        assertEquals(forPath("../a"), forPath("/bucket/ab").relativize(forPath("/bucket/a")));
        assertEquals(forPath(".."), forPath("/bucket/a/b/").relativize(forPath("/bucket/a")));
    }

    @Test
    void relativizeNormalizesDotSegments()
    {
        S3Path base = forPath("/bucket/a/./b");
        S3Path target = forPath("/bucket/a/c");

        assertEquals(forPath("../c"), base.relativize(target));
        assertEquals(forPath("../../c"), forPath("/bucket/a/x/../b/y").relativize(forPath("/bucket/a/b/../c")));
    }

    @Test
    void relativizeKeepsTrailingSlash()
    {
        assertEquals(forPath("b/"), forPath("/bucket/a/").relativize(forPath("/bucket/a/b/")));
        assertEquals(forPath("b/"), forPath("/bucket/a").relativize(forPath("/bucket/a/b/")));
        assertTrue(forPath("/bucket/a").relativize(forPath("/bucket/a/")).toString().isEmpty());
    }

}
