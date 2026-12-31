package org.carlspring.cloud.storage.s3fs;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Keeps track of the open {@link S3FileSystem} instances of one or more {@link S3FileSystemProvider}s, keyed by
 * {@link S3FileSystem#getKey()}. This class is thread-safe.
 * <p>
 * The no-argument {@link S3FileSystemProvider#S3FileSystemProvider()} constructor uses the process-wide
 * {@link #shared()} registry. This is the constructor used by {@link java.util.ServiceLoader} and by
 * {@link java.nio.file.FileSystems}. {@link java.nio.file.FileSystems#newFileSystem(java.net.URI, java.util.Map, ClassLoader)}
 * creates a new provider instance on every call, so filesystems created through it are only visible to other provider
 * instances because they share this default registry.
 * </p>
 * <p>
 * To keep a set of filesystems separate from the rest of the application (for example, per tenant, per Spring
 * application context or per test), create a provider with its own registry:
 * </p>
 * <pre>
 * S3FileSystemProvider provider = new S3FileSystemProvider(new S3FileSystemRegistry());
 * try (FileSystem fs = provider.newFileSystem(uri, env))
 * {
 *     Path path = fs.getPath("/bucket/key");
 * }
 * </pre>
 * <p>
 * Only filesystems in the {@link #shared()} registry can be found by {@link java.nio.file.Path#of(java.net.URI)},
 * {@link java.nio.file.Paths#get(java.net.URI)} and {@link java.nio.file.FileSystems#getFileSystem(java.net.URI)},
 * because the JDK routes these methods to the provider installed by {@link java.util.ServiceLoader}. When using an
 * isolated registry, obtain paths from the filesystem instead ({@link S3FileSystem#getPath(String, String...)}).
 * </p>
 */
public class S3FileSystemRegistry
        implements Closeable
{

    private static final S3FileSystemRegistry SHARED = new S3FileSystemRegistry();

    private final ConcurrentMap<String, S3FileSystem> fileSystems = new ConcurrentHashMap<>();

    /**
     * Creates a new, empty registry that is not shared with any other provider.
     */
    public S3FileSystemRegistry()
    {
    }

    /**
     * Returns the process-wide registry used by {@link S3FileSystemProvider#S3FileSystemProvider()}, and therefore by
     * {@link java.nio.file.FileSystems}, {@link java.nio.file.Path#of(java.net.URI)} and
     * {@link java.nio.file.Paths#get(java.net.URI)}.
     *
     * @return the shared registry.
     */
    public static S3FileSystemRegistry shared()
    {
        return SHARED;
    }

    /**
     * Returns the filesystem registered under the given key.
     *
     * @param key the filesystem key.
     * @return the filesystem registered under the key, or {@code null} if there is none.
     */
    public S3FileSystem get(String key)
    {
        return key != null ? fileSystems.get(key) : null;
    }

    /**
     * Checks whether a filesystem is registered under the given key.
     *
     * @param key the filesystem key.
     * @return {@code true} if a filesystem is registered under the key.
     */
    public boolean contains(String key)
    {
        return key != null && fileSystems.containsKey(key);
    }

    /**
     * Atomically registers the filesystem under its {@link S3FileSystem#getKey() key}, unless another filesystem is
     * already registered under that key.
     *
     * @param fileSystem the filesystem to register; its key must not be {@code null}.
     * @return {@code null} if the filesystem was registered, otherwise the filesystem that is already registered under
     * the same key (in which case the given filesystem is not registered).
     */
    public S3FileSystem putIfAbsent(S3FileSystem fileSystem)
    {
        Objects.requireNonNull(fileSystem, "fileSystem must not be null");
        Objects.requireNonNull(fileSystem.getKey(), "fileSystem key must not be null");

        return fileSystems.putIfAbsent(fileSystem.getKey(), fileSystem);
    }

    /**
     * Removes the filesystem from the registry, but only if this exact instance (compared by identity) is registered
     * under its key. A different filesystem registered under the same key is left in place.
     *
     * @param fileSystem the filesystem to remove.
     * @return {@code true} if the filesystem was removed.
     */
    public boolean remove(S3FileSystem fileSystem)
    {
        if (fileSystem == null || fileSystem.getKey() == null)
        {
            return false;
        }

        // Compare by identity: S3FileSystem.equals() considers filesystems with the same key and endpoint equal, so
        // ConcurrentMap.remove(key, value) would also remove a newer instance registered under the same key.
        final boolean[] removed = { false };
        fileSystems.computeIfPresent(fileSystem.getKey(), (key, registered) -> {
            if (registered == fileSystem)
            {
                removed[0] = true;
                return null;
            }

            return registered;
        });

        return removed[0];
    }

    /**
     * Returns the registered filesystems.
     *
     * @return an unmodifiable snapshot of the registered filesystems.
     */
    public Collection<S3FileSystem> fileSystems()
    {
        return Collections.unmodifiableList(new ArrayList<>(fileSystems.values()));
    }

    /**
     * Closes every registered filesystem, which also removes it from this registry. All filesystems are closed even
     * if some of them fail; the first failure is rethrown with the others added as suppressed exceptions. The registry
     * can still be used afterwards.
     * <p>
     * Closing the {@link #shared()} registry is allowed, but it closes the filesystems of every part of the
     * application that uses the no-argument {@link S3FileSystemProvider} constructor or {@link java.nio.file.FileSystems}.
     * </p>
     *
     * @throws IOException if closing one or more filesystems failed.
     */
    @Override
    public void close()
            throws IOException
    {
        IOException failure = null;

        for (S3FileSystem fileSystem : fileSystems())
        {
            try
            {
                fileSystem.close();
            }
            catch (IOException | RuntimeException e)
            {
                if (failure == null)
                {
                    failure = e instanceof IOException ? (IOException) e : new IOException(e);
                }
                else
                {
                    failure.addSuppressed(e);
                }
            }
            finally
            {
                // Make sure the filesystem is gone even if close() failed before deregistering it.
                remove(fileSystem);
            }
        }

        if (failure != null)
        {
            throw failure;
        }
    }

}
