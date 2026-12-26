package org.carlspring.cloud.storage.s3fs.cache;

import org.carlspring.cloud.storage.s3fs.S3Factory;
import org.carlspring.cloud.storage.s3fs.attribute.S3BasicFileAttributes;

import java.nio.file.attribute.FileTime;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class S3FileAttributesCachePolicyTest
{

    private static final Optional<S3BasicFileAttributes> PRESENT = Optional.of(
            new S3BasicFileAttributes("key", FileTime.fromMillis(0), 1, false, true));

    private static final Optional<S3BasicFileAttributes> MISSING = Optional.empty();

    @Test
    void presentValueUsesPositiveTTL()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(60000, 1000);

        assertThat(policy.expireAfterCreate("k", PRESENT, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(60000));
        assertThat(policy.expireAfterUpdate("k", PRESENT, 0, 5)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(60000));
    }

    @Test
    void emptyValueUsesNegativeTTL()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(60000, 1000);

        assertThat(policy.expireAfterCreate("k", MISSING, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(1000));
        assertThat(policy.expireAfterUpdate("k", MISSING, 0, 5)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(1000));
    }

    @Test
    void expireAfterReadKeepsCurrentDuration()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(60000, 1000);

        assertThat(policy.expireAfterRead("k", PRESENT, 0, 42)).isEqualTo(42);
        assertThat(policy.expireAfterRead("k", MISSING, 0, 42)).isEqualTo(42);
    }

    @Test
    void singleArgConstructorUsesDefaultNegativeTTL()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(60000);

        assertThat(policy.getTTL()).isEqualTo(60000);
        assertThat(policy.getNegativeTTL()).isEqualTo(S3Factory.CACHE_ATTRIBUTES_NEGATIVE_TTL_DEFAULT);
        assertThat(S3Factory.CACHE_ATTRIBUTES_NEGATIVE_TTL_DEFAULT).isEqualTo(1000);
    }

    @Test
    void singleArgConstructorNeverExceedsPositiveTTL()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(200);

        assertThat(policy.getNegativeTTL()).isEqualTo(200);
        assertThat(policy.expireAfterCreate("k", MISSING, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(200));
    }

    @Test
    void settersUpdateTTLs()
    {
        S3FileAttributesCachePolicy policy = new S3FileAttributesCachePolicy(60000, 1000);
        policy.setTTL(5000);
        policy.setNegativeTTL(0);

        assertThat(policy.expireAfterCreate("k", PRESENT, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(5000));
        assertThat(policy.expireAfterCreate("k", MISSING, 0)).isZero();
    }

    @Test
    void negativeValuesBehaveLikeZero()
    {
        // Single-arg constructor: Math.min(default, -1) == -1, so neither hits nor misses are cached.
        S3FileAttributesCachePolicy single = new S3FileAttributesCachePolicy(-1);
        assertThat(single.expireAfterCreate("k", PRESENT, 0)).isZero();
        assertThat(single.expireAfterCreate("k", MISSING, 0)).isZero();
        assertThat(single.expireAfterUpdate("k", PRESENT, 0, 5)).isZero();
        assertThat(single.expireAfterUpdate("k", MISSING, 0, 5)).isZero();

        S3FileAttributesCachePolicy negativeMiss = new S3FileAttributesCachePolicy(60000, -1);
        assertThat(negativeMiss.expireAfterCreate("k", PRESENT, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(60000));
        assertThat(negativeMiss.expireAfterCreate("k", MISSING, 0)).isZero();

        S3FileAttributesCachePolicy negativeHit = new S3FileAttributesCachePolicy(-1, 1000);
        assertThat(negativeHit.expireAfterCreate("k", PRESENT, 0)).isZero();
        assertThat(negativeHit.expireAfterCreate("k", MISSING, 0)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(1000));

        // Getters keep returning the configured values.
        assertThat(negativeMiss.getNegativeTTL()).isEqualTo(-1);
        assertThat(negativeHit.getTTL()).isEqualTo(-1);
    }

}
