package org.carlspring.cloud.storage.s3fs;

import org.carlspring.cloud.storage.s3fs.util.S3ClientMock;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;

import java.io.IOException;
import java.nio.file.FileSystem;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;
import static org.carlspring.cloud.storage.s3fs.S3FileSystemProvider.S3_FACTORY_CLASS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

public abstract class S3UnitTestBase extends BaseTest
{

    /**
     * The isolated registry of {@link #s3fsProvider}; a new one is created for every test.
     */
    protected S3FileSystemRegistry registry;

    protected S3FileSystemProvider s3fsProvider;

    protected FileSystem fileSystem;

    @BeforeEach
    public void setProperties()
    {
        System.clearProperty(S3FileSystemProvider.S3_FACTORY_CLASS);
        System.clearProperty(ACCESS_KEY);
        System.clearProperty(SECRET_KEY);

        System.setProperty(S3_FACTORY_CLASS, "org.carlspring.cloud.storage.s3fs.util.S3MockFactory");
    }

    @BeforeEach
    public void setupS3fsProvider()
    {
        registry = new S3FileSystemRegistry();
        s3fsProvider = spy(new S3FileSystemProvider(registry));

        // stub the possibility to add system envs var
        doReturn(false).when(s3fsProvider).overloadPropertiesWithSystemEnv(any(Properties.class), anyString());
        doReturn(new Properties()).when(s3fsProvider).loadAmazonProperties();
    }

    @AfterEach
    public void closeMemory()
    {
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.close();

        closeQuietly(registry);

        // Tests that exercise the JDK entry points (FileSystems.*, Paths.get(URI)) go through the installed provider,
        // which uses the shared registry. Close those filesystems too, so they don't leak into other tests.
        closeQuietly(S3FileSystemRegistry.shared());
    }

    private static void closeQuietly(S3FileSystemRegistry registry)
    {
        if (registry == null)
        {
            return;
        }

        try
        {
            registry.close();
        }
        catch (Exception e)
        {
            //ignore
        }
    }

    @AfterEach
    public void tearDown()
            throws IOException
    {
        try
        {
            if (s3fsProvider != null)
            {
                s3fsProvider.close((S3FileSystem) fileSystem);
            }

            if (fileSystem != null)
            {
                fileSystem.close();
            }
        }
        catch (Throwable ignored)
        {
        }
    }

    public S3FileSystemProvider getS3fsProvider()
    {
        return this.s3fsProvider;
    }

}
