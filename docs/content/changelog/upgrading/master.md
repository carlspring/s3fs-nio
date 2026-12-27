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

