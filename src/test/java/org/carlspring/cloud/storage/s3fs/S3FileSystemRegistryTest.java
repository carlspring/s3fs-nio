package org.carlspring.cloud.storage.s3fs;

import org.carlspring.cloud.storage.s3fs.util.S3EndpointConstant;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.FileSystemAlreadyExistsException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class S3FileSystemRegistryTest
        extends S3UnitTestBase
{

    private static final URI URI_TEST = S3EndpointConstant.S3_GLOBAL_URI_TEST;

    private static final Map<String, ?> ENV = ImmutableMap.<String, Object>builder()
                                                          .put(ACCESS_KEY, "access_key")
                                                          .put(SECRET_KEY, "secret_key")
                                                          .build();

    @Test
    void providerUsesSharedRegistryByDefault()
    {
        assertSame(S3FileSystemRegistry.shared(), new S3FileSystemProvider().getRegistry());
        assertSame(registry, s3fsProvider.getRegistry());
        assertNotSame(S3FileSystemRegistry.shared(), registry);
    }

    @Test
    void providerRejectsNullRegistry()
    {
        assertThrows(NullPointerException.class, () -> new S3FileSystemProvider(null));
    }

    @Test
    void registryOperations()
    {
        S3FileSystem fs1 = newUnregisteredFileSystem("key");
        S3FileSystem fs2 = newUnregisteredFileSystem("key");

        assertFalse(registry.contains("key"));
        assertNull(registry.get("key"));
        assertNull(registry.get(null));

        assertNull(registry.putIfAbsent(fs1));
        assertSame(fs1, registry.putIfAbsent(fs2));

        assertTrue(registry.contains("key"));
        assertSame(fs1, registry.get("key"));

        // Only the registered instance can be removed.
        assertFalse(registry.remove(fs2));
        assertSame(fs1, registry.get("key"));

        assertTrue(registry.remove(fs1));
        assertFalse(registry.contains("key"));
        assertFalse(registry.remove(fs1));
    }

    @Test
    void putIfAbsentRejectsFileSystemWithoutKey()
    {
        S3FileSystem fs = newUnregisteredFileSystem(null);

        assertThrows(NullPointerException.class, () -> registry.putIfAbsent(fs));
        assertFalse(registry.remove(fs));
    }

    @Test
    void fileSystemsReturnsUnmodifiableSnapshot()
    {
        S3FileSystem fs1 = newUnregisteredFileSystem("key1");
        S3FileSystem fs2 = newUnregisteredFileSystem("key2");
        registry.putIfAbsent(fs1);

        Collection<S3FileSystem> snapshot = registry.fileSystems();
        registry.putIfAbsent(fs2);

        assertEquals(Collections.singletonList(fs1), new ArrayList<>(snapshot));
        assertThrows(UnsupportedOperationException.class, () -> snapshot.add(fs2));
        assertEquals(2, registry.fileSystems().size());
    }

    @Test
    void closeClosesAllFileSystemsAndEmptiesRegistry()
            throws IOException
    {
        S3FileSystem fs1 = (S3FileSystem) s3fsProvider.newFileSystem(URI.create("s3://endpoint1/"), null);
        S3FileSystem fs2 = (S3FileSystem) s3fsProvider.newFileSystem(URI.create("s3://endpoint2/"), null);

        registry.close();

        assertFalse(fs1.isOpen());
        assertFalse(fs2.isOpen());
        assertTrue(registry.fileSystems().isEmpty());

        // The registry can still be used.
        S3FileSystem fs3 = (S3FileSystem) s3fsProvider.newFileSystem(URI.create("s3://endpoint1/"), null);
        assertSame(fs3, s3fsProvider.getFileSystem(URI.create("s3://endpoint1/")));
    }

    @Test
    void closeClosesRemainingFileSystemsWhenOneFails()
            throws IOException
    {
        S3FileSystem failing1 = spy(newUnregisteredFileSystem("failing1"));
        S3FileSystem failing2 = spy(newUnregisteredFileSystem("failing2"));
        S3FileSystem fs = newUnregisteredFileSystem("ok");

        IOException failure1 = new IOException("failure 1");
        IOException failure2 = new IOException("failure 2");
        doThrow(failure1).when(failing1).close();
        doThrow(failure2).when(failing2).close();

        registry.putIfAbsent(failing1);
        registry.putIfAbsent(failing2);
        registry.putIfAbsent(fs);

        IOException thrown = assertThrows(IOException.class, () -> registry.close());

        assertTrue(thrown == failure1 || thrown == failure2);
        assertEquals(1, thrown.getSuppressed().length);
        assertFalse(fs.isOpen());
        assertTrue(registry.fileSystems().isEmpty());
    }

    @Test
    void providersWithSeparateRegistriesAreIsolated()
            throws IOException
    {
        S3FileSystemRegistry otherRegistry = new S3FileSystemRegistry();
        try
        {
            S3FileSystemProvider provider1 = new S3FileSystemProvider(registry);
            S3FileSystemProvider provider2 = new S3FileSystemProvider(otherRegistry);

            S3FileSystem fs1 = (S3FileSystem) provider1.newFileSystem(URI_TEST, ENV);
            S3FileSystem fs2 = (S3FileSystem) provider2.newFileSystem(URI_TEST, ENV);

            assertNotSame(fs1, fs2);
            assertEquals(fs1.getKey(), fs2.getKey());
            assertSame(fs1, provider1.getFileSystem(URI_TEST, ENV));
            assertSame(fs2, provider2.getFileSystem(URI_TEST, ENV));

            fs1.close();

            assertFalse(fs1.isOpen());
            assertTrue(fs2.isOpen());
            assertSame(fs2, otherRegistry.get(fs2.getKey()));
        }
        finally
        {
            otherRegistry.close();
        }
    }

    @Test
    void providersWithDefaultConstructorShareRegistry()
            throws IOException
    {
        URI uri = URI.create("s3://shared-registry.test/");

        S3FileSystemProvider provider1 = new S3FileSystemProvider();
        S3FileSystemProvider provider2 = new S3FileSystemProvider();

        FileSystem fs = provider1.newFileSystem(uri, ENV);
        try
        {
            assertSame(fs, provider2.getFileSystem(uri, ENV));
            assertTrue(S3FileSystemRegistry.shared().fileSystems().contains(fs));
            assertThrows(FileSystemAlreadyExistsException.class, () -> provider2.newFileSystem(uri, ENV));
        }
        finally
        {
            fs.close();
        }

        assertFalse(S3FileSystemRegistry.shared().fileSystems().contains(fs));
    }

    @Test
    void closingOldFileSystemDoesNotDeregisterNewOne()
            throws IOException
    {
        S3FileSystem oldFs = (S3FileSystem) s3fsProvider.newFileSystem(URI_TEST, null);
        oldFs.close();

        S3FileSystem newFs = (S3FileSystem) s3fsProvider.newFileSystem(URI_TEST, null);

        // Closing the old instance again, directly or through the provider, must leave the new one registered.
        oldFs.close();
        s3fsProvider.close(oldFs);

        assertSame(newFs, s3fsProvider.getFileSystem(URI_TEST));
        assertTrue(newFs.isOpen());
    }

    @Test
    void closedFileSystemReportsClosedAfterNewOneWithSameKeyIsCreated()
            throws IOException
    {
        S3FileSystem oldFs = (S3FileSystem) s3fsProvider.newFileSystem(URI_TEST, null);
        assertTrue(oldFs.isOpen());
        assertTrue(s3fsProvider.isOpen(oldFs));

        oldFs.close();
        oldFs.close(); // idempotent

        S3FileSystem newFs = (S3FileSystem) s3fsProvider.newFileSystem(URI_TEST, null);

        assertEquals(oldFs.getKey(), newFs.getKey());
        assertFalse(oldFs.isOpen());
        assertFalse(s3fsProvider.isOpen(oldFs));
        assertTrue(newFs.isOpen());
    }

    @Test
    void closingThroughProviderClosesFileSystem()
            throws IOException
    {
        S3FileSystem fs = (S3FileSystem) s3fsProvider.newFileSystem(URI_TEST, null);

        s3fsProvider.close(fs);

        assertFalse(fs.isOpen());
        assertFalse(s3fsProvider.getRegistry().contains(fs.getKey()));
    }

    @Test
    void unregisteredFileSystemIsOpenUntilClosed()
            throws IOException
    {
        S3FileSystem fs = new S3FileSystem(s3fsProvider, null, S3MockFactory.getS3ClientMock(), "endpoint");

        assertTrue(fs.isOpen());

        fs.close();

        assertFalse(fs.isOpen());
    }

    @Test
    void newFileSystemClosesClientOfLoserWhenRegistrationRaces()
    {
        S3Client winnerClient = mock(S3Client.class);
        S3Client loserClient = mock(S3Client.class);
        S3FileSystem[] winner = new S3FileSystem[1];

        // Simulate another thread registering a filesystem while this one is being created.
        doAnswer(invocation -> {
            String key = s3fsProvider.getFileSystemKey(invocation.getArgument(0), invocation.getArgument(1));
            winner[0] = new S3FileSystem(s3fsProvider, key, winnerClient, "endpoint");
            registry.putIfAbsent(winner[0]);
            return new S3FileSystem(s3fsProvider, key, loserClient, "endpoint");
        }).when(s3fsProvider).createFileSystem(any(URI.class), any(Properties.class));

        URI uri = URI.create("s3://access:secret@race.test/");
        FileSystemAlreadyExistsException e = assertThrows(FileSystemAlreadyExistsException.class,
                                                          () -> s3fsProvider.newFileSystem(uri, null));

        assertEquals("File system s3://access:__REDACTED__@race.test/ already exists", e.getMessage());
        assertSame(winner[0], registry.get(winner[0].getKey()));
        verify(loserClient).close();
        verify(winnerClient, never()).close();
    }

    @Test
    void getFileSystemReturnsWinnerWhenRegistrationRaces()
    {
        S3Client loserClient = mock(S3Client.class);
        S3FileSystem[] winner = new S3FileSystem[1];

        doAnswer(invocation -> {
            String key = s3fsProvider.getFileSystemKey(invocation.getArgument(0), invocation.getArgument(1));
            winner[0] = new S3FileSystem(s3fsProvider, key, mock(S3Client.class), "endpoint");
            registry.putIfAbsent(winner[0]);
            return new S3FileSystem(s3fsProvider, key, loserClient, "endpoint");
        }).when(s3fsProvider).createFileSystem(any(URI.class), any(Properties.class));

        FileSystem fs = s3fsProvider.getFileSystem(URI_TEST, null);

        assertSame(winner[0], fs);
        verify(loserClient).close();
    }

    @Test
    void concurrentNewFileSystemRegistersExactlyOne()
            throws Exception
    {
        final int threads = 4;
        final CyclicBarrier barrier = new CyclicBarrier(threads);
        final List<S3FileSystem> created = Collections.synchronizedList(new ArrayList<>());

        // Hold every thread inside createFileSystem until all of them got past the "already exists" check.
        doAnswer(invocation -> {
            String key = s3fsProvider.getFileSystemKey(invocation.getArgument(0), invocation.getArgument(1));
            S3FileSystem fs = new S3FileSystem(s3fsProvider, key, mock(S3Client.class), "endpoint");
            created.add(fs);
            barrier.await(10, TimeUnit.SECONDS);
            return fs;
        }).when(s3fsProvider).createFileSystem(any(URI.class), any(Properties.class));

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try
        {
            List<Callable<FileSystem>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++)
            {
                tasks.add(() -> s3fsProvider.newFileSystem(URI_TEST, null));
            }

            List<FileSystem> succeeded = new ArrayList<>();
            int alreadyExists = 0;
            for (Future<FileSystem> future : executor.invokeAll(tasks, 30, TimeUnit.SECONDS))
            {
                try
                {
                    succeeded.add(future.get());
                }
                catch (ExecutionException e)
                {
                    assertInstanceOf(FileSystemAlreadyExistsException.class, e.getCause());
                    alreadyExists++;
                }
            }

            assertEquals(1, succeeded.size());
            assertEquals(threads - 1, alreadyExists);
            assertEquals(threads, created.size());

            S3FileSystem winner = (S3FileSystem) succeeded.get(0);
            assertSame(winner, registry.get(winner.getKey()));
            assertEquals(1, registry.fileSystems().size());

            for (S3FileSystem fs : created)
            {
                if (fs == winner)
                {
                    verify(fs.getClient(), never()).close();
                }
                else
                {
                    verify(fs.getClient()).close();
                }
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private S3FileSystem newUnregisteredFileSystem(String key)
    {
        return new S3FileSystem(s3fsProvider, key, mock(S3Client.class), "endpoint");
    }

}
