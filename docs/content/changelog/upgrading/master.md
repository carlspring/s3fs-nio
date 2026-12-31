# Upgrading notes and deprecation notices for next release

## Writing files

* Objects written through `Files.newOutputStream()`, `Files.write()`, etc. no longer get `x-amz-meta-content-type`
  and `x-amz-meta-content-length` user metadata. `Content-Type` and `Cache-Control` are set as standard headers
  instead, for both small files and multipart uploads. Code that read the content type from the user metadata should
  use the `Content-Type` header (e.g. `HeadObjectResponse#contentType()`).
* The multipart upload part size now grows as a file is written (see
  [Writing files](../../reference/configuration-options.md#writing-files)), so files larger than about 48.8 GiB can be
  written.
* `S3OutputStream#close()` now always leaves the stream closed, even if it throws. A multipart upload that could not be
  completed is aborted.

## Filesystem registry

* Open filesystems are now kept in an `S3FileSystemRegistry` instead of a static map in `S3FileSystemProvider`.
  `new S3FileSystemProvider()` uses the shared `S3FileSystemRegistry.shared()`, so existing code behaves as before.
  The new `S3FileSystemProvider(S3FileSystemRegistry)` constructor gives a provider its own, isolated registry (see
  [Filesystem Registries](../../reference/filesystem-registries.md)).
* `S3FileSystem.isOpen()` now reflects the instance: it returns `false` after that instance is closed, even if a new
  filesystem with the same key has been created. Before, it only checked whether some filesystem with the same key
  was registered.
* Closing a filesystem only removes that instance from the registry. Before, closing an old instance also removed a
  newer filesystem with the same key.
* Concurrent `newFileSystem()` calls for the same key no longer replace each other's filesystem: one call succeeds and
  the others throw `FileSystemAlreadyExistsException`. The S3 clients of the filesystems that were not registered are
  closed.
* The `protected static S3FileSystemProvider#getFilesystems()` test hook was removed. Use
  `S3FileSystemRegistry#fileSystems()` instead.
