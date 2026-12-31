# Filesystem Registries

`S3FileSystemProvider` keeps its open filesystems in an `S3FileSystemRegistry`, keyed by endpoint and access key.
Only one filesystem per key can be open in a registry; `newFileSystem()` throws `FileSystemAlreadyExistsException` for
a second one.

## The shared registry

`new S3FileSystemProvider()` uses a process-wide registry, `S3FileSystemRegistry.shared()`. This is the constructor
used by `ServiceLoader`, so `FileSystems.newFileSystem(...)`, `FileSystems.getFileSystem(URI)`, `Paths.get(URI)` and
`Path.of(URI)` all work with the shared registry.

`FileSystems.newFileSystem(URI, Map, ClassLoader)` creates a new provider instance on every call. A filesystem created
this way can still be found later through `FileSystems.getFileSystem(URI)` because all these providers share the same
registry.

## Isolated registries

To keep filesystems separate from the rest of the application (for example per tenant, per Spring application context
or per test), create a provider with its own registry:

```java
S3FileSystemProvider provider = new S3FileSystemProvider(new S3FileSystemRegistry());
```

Filesystems created through this provider are not visible to other providers, so two parts of an application can each
open a filesystem for the same endpoint and access key, and closing one doesn't affect the other.

`Path.of(URI)`, `Paths.get(URI)` and `FileSystems.getFileSystem(URI)` only see the shared registry, because the JDK
routes them to the provider installed by `ServiceLoader`. With an isolated registry, get paths from the filesystem
(`fs.getPath(...)`) and look up filesystems through the provider (`provider.getFileSystem(uri)`).

### Plain Java

```java
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;

Map<String, String> env = new HashMap<>();
env.put(ACCESS_KEY, "access-key");
env.put(SECRET_KEY, "secret-key");

S3FileSystemProvider provider = new S3FileSystemProvider(new S3FileSystemRegistry());

try (FileSystem fs = provider.newFileSystem(URI.create("s3:///"), env))
{
    Path path = fs.getPath("/my-bucket/path/to/file.txt");
    Files.write(path, "Hello".getBytes(StandardCharsets.UTF_8));
}
```

### Spring

```java
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;

@Configuration
public class S3Config
{

    @Value("${aws.accessKey}")
    private String accessKey;

    @Value("${aws.secretKey}")
    private String secretKey;


    @Bean(destroyMethod = "close")
    public S3FileSystemRegistry s3FileSystemRegistry()
    {
        return new S3FileSystemRegistry();
    }

    @Bean
    public S3FileSystemProvider s3FileSystemProvider(S3FileSystemRegistry registry)
    {
        return new S3FileSystemProvider(registry);
    }

    @Bean(destroyMethod = "close")
    public FileSystem s3FileSystem(S3FileSystemProvider provider)
            throws IOException
    {
        Map<String, String> env = new HashMap<>();
        env.put(ACCESS_KEY, accessKey);
        env.put(SECRET_KEY, secretKey);

        return provider.newFileSystem(URI.create("s3:///"), env);
    }

}
```

Each application context gets its own registry. When the context shuts down, the `FileSystem` bean is closed, and
closing the registry closes any other filesystem that was created through the provider. Other contexts are not
affected.

## Closing filesystems

* `S3FileSystem.close()` removes that instance from its registry. A newer filesystem registered under the same key is
  left in place. Closing a filesystem more than once has no effect.
* `isOpen()` returns `false` once that instance has been closed, even if a new filesystem with the same key has been
  created since.
* `S3FileSystemRegistry.close()` closes every filesystem in the registry. The registry can be used again afterwards.
  Closing `S3FileSystemRegistry.shared()` closes the filesystems of everything that uses `FileSystems` or
  `new S3FileSystemProvider()`, so avoid it outside of tests.
* Closing a filesystem doesn't close its `S3Client`.
