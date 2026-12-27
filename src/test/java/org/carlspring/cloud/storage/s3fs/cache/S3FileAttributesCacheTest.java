package org.carlspring.cloud.storage.s3fs.cache;

import org.carlspring.cloud.storage.s3fs.S3FileSystem;
import org.carlspring.cloud.storage.s3fs.S3FileSystemProvider;
import org.carlspring.cloud.storage.s3fs.S3Path;
import org.carlspring.cloud.storage.s3fs.attribute.S3BasicFileAttributes;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;

import java.io.IOException;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class S3FileAttributesCacheTest
{

    /**
     * Fake clock for the cache, in nanoseconds.
     */
    private final AtomicLong nanos = new AtomicLong();

    /**
     * Simulated S3 contents: cache key -> attributes. An absent key means "the object does not exist".
     */
    private final Map<String, S3BasicFileAttributes> remote = new HashMap<>();

    private final AtomicInteger fetches = new AtomicInteger();

    private S3FileSystem fileSystem;

    @BeforeEach
    void setUp()
    {
        fileSystem = new S3FileSystem(new S3FileSystemProvider(), null, S3MockFactory.getS3ClientMock(), "mirror.test");
    }

    @AfterEach
    void tearDown()
            throws IOException
    {
        fileSystem.close();
    }

    private S3FileAttributesCache newCache(int ttl, int negativeTTL)
    {
        return new S3FileAttributesCache(ttl, negativeTTL, 100, nanos::get)
        {
            @Override
            protected S3BasicFileAttributes fetchAttribute(S3Path path, String key)
            {
                fetches.incrementAndGet();
                return remote.get(key);
            }
        };
    }

    private void advanceMillis(long millis)
    {
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }

    private S3Path path(String path)
    {
        return (S3Path) fileSystem.getPath(path);
    }

    private void putRemotely(S3Path path, long size)
    {
        String key = S3FileAttributesCache.generateCacheKey(path, BasicFileAttributes.class);
        remote.put(key, new S3BasicFileAttributes(path.getKey(), FileTime.fromMillis(0), size, false, true));
    }

    @Test
    void missBecomesVisibleAfterNegativeTTL()
            throws IOException
    {
        S3FileAttributesCache cache = newCache(60000, 1000);
        S3Path file = path("/bucket/file.txt");

        // A burst of lookups within the negative TTL is deduplicated.
        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(fetches.get()).isEqualTo(1);

        // Another process / file system creates the object.
        putRemotely(file, 10);

        advanceMillis(999);
        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(fetches.get()).isEqualTo(1);

        advanceMillis(1);
        S3BasicFileAttributes attrs = cache.get(file, BasicFileAttributes.class);
        assertThat(attrs).isNotNull();
        assertThat(attrs.size()).isEqualTo(10);
        assertThat(fetches.get()).isEqualTo(2);
    }

    @Test
    void positiveEntryOutlivesNegativeTTL()
            throws IOException
    {
        S3FileAttributesCache cache = newCache(60000, 1000);
        S3Path file = path("/bucket/file.txt");
        putRemotely(file, 10);

        assertThat(cache.get(file, BasicFileAttributes.class).size()).isEqualTo(10);

        // Changed remotely, but positive entries are kept for the positive TTL.
        putRemotely(file, 20);
        advanceMillis(30000);
        assertThat(cache.get(file, BasicFileAttributes.class).size()).isEqualTo(10);
        assertThat(fetches.get()).isEqualTo(1);

        advanceMillis(30000);
        assertThat(cache.get(file, BasicFileAttributes.class).size()).isEqualTo(20);
        assertThat(fetches.get()).isEqualTo(2);
    }

    @Test
    void zeroNegativeTTLDoesNotCacheMisses()
            throws IOException
    {
        S3FileAttributesCache cache = newCache(60000, 0);
        S3Path file = path("/bucket/file.txt");

        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(cache.contains(file, BasicFileAttributes.class)).isFalse();

        putRemotely(file, 10);

        // No time has passed at all - the miss must still not be served from the cache.
        assertThat(cache.get(file, BasicFileAttributes.class)).isNotNull();
        assertThat(fetches.get()).isEqualTo(2);
        assertThat(cache.contains(file, BasicFileAttributes.class)).isTrue();
    }

    @Test
    void twoArgConstructorUsesDefaultNegativeTTL()
    {
        assertThat(new S3FileAttributesCache(60000, 100).getCacheTTL()).isEqualTo(60000);
        assertThat(new S3FileAttributesCache(60000, 100).getNegativeCacheTTL()).isEqualTo(1000);
        assertThat(new S3FileAttributesCache(200, 100).getNegativeCacheTTL()).isEqualTo(200);
    }

    @Test
    void negativeTTLDisablesCaching()
            throws IOException
    {
        // Two-arg constructor (legacy config ttl=-1): Math.min(default, -1) == -1 for misses too.
        S3FileAttributesCache legacy = new S3FileAttributesCache(-1, 100);
        assertThat(legacy.getNegativeCacheTTL()).isEqualTo(-1);

        S3Path file = path("/bucket/file.txt");
        legacy.put(file, new S3BasicFileAttributes(file.getKey(), FileTime.fromMillis(0), 10, false, true));
        assertThat(legacy.contains(file, BasicFileAttributes.class)).isFalse();
        legacy.put(file, (S3BasicFileAttributes) null);
        assertThat(legacy.contains(file, BasicFileAttributes.class)).isFalse();

        // Every lookup goes to S3, for both misses and hits.
        S3FileAttributesCache cache = newCache(-1, -1);
        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(fetches.get()).isEqualTo(2);

        putRemotely(file, 10);
        assertThat(cache.get(file, BasicFileAttributes.class).size()).isEqualTo(10);
        assertThat(cache.get(file, BasicFileAttributes.class).size()).isEqualTo(10);
        assertThat(fetches.get()).isEqualTo(4);
        assertThat(cache.contains(file, BasicFileAttributes.class)).isFalse();
    }

    @Test
    void negativeNegativeTTLOnlyDisablesCachingOfMisses()
            throws IOException
    {
        S3FileAttributesCache cache = newCache(60000, -1);
        S3Path file = path("/bucket/file.txt");

        assertThat(cache.get(file, BasicFileAttributes.class)).isNull();
        assertThat(cache.contains(file, BasicFileAttributes.class)).isFalse();

        putRemotely(file, 10);
        assertThat(cache.get(file, BasicFileAttributes.class)).isNotNull();
        assertThat(cache.get(file, BasicFileAttributes.class)).isNotNull();
        assertThat(fetches.get()).isEqualTo(2);
    }

}
