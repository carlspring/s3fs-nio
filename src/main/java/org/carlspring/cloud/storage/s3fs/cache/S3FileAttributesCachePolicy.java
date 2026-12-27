package org.carlspring.cloud.storage.s3fs.cache;

import com.github.benmanes.caffeine.cache.Expiry;
import org.carlspring.cloud.storage.s3fs.S3Factory;
import org.carlspring.cloud.storage.s3fs.attribute.S3BasicFileAttributes;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Expiry policy for the {@link S3FileAttributesCache}. Attributes of existing paths are kept for {@link #getTTL()},
 * while non-existent paths (empty values) are kept for the - usually much shorter - {@link #getNegativeTTL()}, so that
 * objects created by other processes become visible quickly.
 */
public class S3FileAttributesCachePolicy implements Expiry<String, Optional<S3BasicFileAttributes>>
{

    private int cacheTTL;

    private int negativeCacheTTL;

    /**
     * Uses {@link S3Factory#CACHE_ATTRIBUTES_NEGATIVE_TTL_DEFAULT} as the negative TTL, but never more than
     * {@code cacheTTL}.
     *
     * @param cacheTTL TTL in milliseconds for existing paths.
     */
    public S3FileAttributesCachePolicy(int cacheTTL)
    {
        this(cacheTTL, Math.min(S3Factory.CACHE_ATTRIBUTES_NEGATIVE_TTL_DEFAULT, cacheTTL));
    }

    /**
     * @param cacheTTL         TTL in milliseconds for existing paths.
     * @param negativeCacheTTL TTL in milliseconds for non-existent paths ({@code 0} disables caching them).
     */
    public S3FileAttributesCachePolicy(int cacheTTL, int negativeCacheTTL)
    {
        this.cacheTTL = cacheTTL;
        this.negativeCacheTTL = negativeCacheTTL;
    }

    /**
     * @return TTL in milliseconds for existing paths.
     */
    public int getTTL()
    {
        return cacheTTL;
    }

    /**
     * @param cacheTTL TTL in milliseconds for existing paths.
     */
    public void setTTL(int cacheTTL)
    {
        this.cacheTTL = cacheTTL;
    }

    /**
     * @return TTL in milliseconds for non-existent paths.
     */
    public int getNegativeTTL()
    {
        return negativeCacheTTL;
    }

    /**
     * @param negativeCacheTTL TTL in milliseconds for non-existent paths ({@code 0} disables caching them).
     */
    public void setNegativeTTL(int negativeCacheTTL)
    {
        this.negativeCacheTTL = negativeCacheTTL;
    }

    @Override
    public long expireAfterCreate(String key, Optional<S3BasicFileAttributes> value, long currentTime)
    {
        // Set initial TTL upon creation
        return ttlFor(value);
    }

    @Override
    public long expireAfterUpdate(String key, Optional<S3BasicFileAttributes> value, long currentTime, long currentDuration)
    {
        // Reset TTL on update
        return ttlFor(value);
    }

    @Override
    public long expireAfterRead(String key, Optional<S3BasicFileAttributes> value, long currentTime, long currentDuration)
    {
        // Use already assigned TTL.
        return currentDuration;
    }

    private long ttlFor(Optional<S3BasicFileAttributes> value)
    {
        // Negative TTLs are treated as 0 (no caching) for backwards compatibility.
        return TimeUnit.MILLISECONDS.toNanos(Math.max(0, value.isPresent() ? cacheTTL : negativeCacheTTL));
    }

}
