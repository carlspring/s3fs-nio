# Configuration Options

## Environment Variables

A complete list of environment variables which can be set to configure the client.

| Key                                 | Default | Description                                                                                                             |
|-------------------------------------|---------|-------------------------------------------------------------------------------------------------------------------------|
| s3fs.access.key                     | none    | <small>AWS access key, used to identify the user interacting with AWS</small>                                           |
| s3fs.secret.key                     | none    | <small>AWS secret access key, used to authenticate the user interacting with AWS</small>                                |
| s3fs.request.metric.collector.class | TODO    | <small>Fully-qualified class name to instantiate an AWS SDK request/response metric collector</small>                   |
| s3fs.cache.attributes.ttl           | `60000` | <small>TTL for the cached file attributes (in millis)</small>                                                           | 
| s3fs.cache.attributes.negative.ttl  | `1000`  | <small>TTL for cached "does not exist" results (in millis); `0` disables caching them. See [below](#attributes-cache)</small> |
| s3fs.cache.attributes.size          | `30000` | <small>Total size of cached file attributes</small>                                                                     |
| s3fs.connection.timeout             | TODO    | <small>Timeout (in milliseconds) for establishing a connection to a remote service</small>                              |
| s3fs.max.connections                | TODO    | <small>Maximum number of connections allowed in a connection pool</small>                                               |
| s3fs.max.retry.error                | TODO    | <small>Maximum number of times that a single request should be retried, assuming it fails for a retryable error</small> |
| s3fs.protocol                       | TODO    | <small>Protocol (HTTP or HTTPS) to use when connecting to AWS</small>                                                   |
| s3fs.proxy.domain                   | none    | <small>For NTLM proxies: The Windows domain name to use when authenticating with the proxy</small>                      |
| s3fs.proxy.protocol                 | none    | <small>Proxy connection protocol.</small>                                                                               |
| s3fs.proxy.host                     | none    | <small>Proxy host name either from the configured endpoint or from the "http.proxyHost" system property</small>         |
| s3fs.proxy.password                 | none    | <small>The password to use when connecting through a proxy</small>                                                      |
| s3fs.proxy.port                     | none    | <small>Proxy port either from the configured endpoint or from the "http.proxyPort" system property</small>              |
| s3fs.proxy.username                 | none    | <small>The username to use when connecting through a proxy</small>                                                      |
| s3fs.proxy.workstation              | none    | <small>For NTLM proxies: The Windows workstation name to use when authenticating with the proxy</small>                 |
| s3fs.region                         | none    | <small>The AWS Region to configure the client</small>                                                                   |
| s3fs.socket.send.buffer.size.hint   | TODO    | <small>The size hint (in bytes) for the low level TCP send buffer</small>                                               |
| s3fs.socket.receive.buffer.size.hint | TODO    | <small>The size hint (in bytes) for the low level TCP receive buffer</small>                                            |
| s3fs.socket.timeout                 | TODO    | <small>Timeout (in milliseconds) for each read to the underlying socket</small>                                         |
| s3fs.user.agent.prefix              | TODO    | <small>Prefix of the user agent that is sent with each request to AWS</small>                                           |
| s3fs.amazon.s3.factory.class        | TODO    | <small>Fully-qualified class name to instantiate a S3 factory base class which creates a S3 client instance</small>     |
| s3fs.signer.override                | TODO    | <small>Fully-qualified class name to define the signer that should be used when authenticating with AWS</small>         |
| s3fs.path.style.access              | TODO    | <small>Boolean that indicates whether the client uses path-style access for all requests</small>                        |
| s3fs.request.header.cache-control   | blank   | <small>Value of the `Cache-Control` header set on objects written through the file system (i.e. `PutObjectRequest`, `CreateMultipartUploadRequest`, etc). Not sent when blank.</small> |

## Attributes cache

Each `S3FileSystem` instance keeps its own in-memory cache of file attributes, so that repeated calls such as
`Files.exists()` or `Files.readAttributes()` don't each send a request to S3. The cache is not shared between
`S3FileSystem` instances, processes or nodes, and only sees changes made through its own instance:

* Attributes of existing objects are cached for `s3fs.cache.attributes.ttl`. Changes to, or deletions of, those objects
  made elsewhere may not be visible for up to that long.
* The fact that a path does *not* exist is cached for the much shorter `s3fs.cache.attributes.negative.ttl`, so objects
  created elsewhere become visible within that time. Set it to `0` to never cache such results.

A value of `0` disables caching for the corresponding kind of result. Negative values are treated the same as `0`.

In multi-node setups, lower these values if other nodes' writes need to be seen sooner, at the cost of more requests
to S3.

## Writing files

Files written through `Files.newOutputStream()`, `Files.write()`, `Files.copy(InputStream, Path)`, etc. are uploaded
with a single `PutObject` request if they are smaller than 5 MiB, and as a multipart upload otherwise. Both kinds of
upload set the same headers:

* `Content-Type` is detected from the file name.
* `Cache-Control` is set from `s3fs.request.header.cache-control`, if it is not blank.

Neither of them is stored as user metadata (`x-amz-meta-*`).

The total size of the file is not known while it is being written, and Amazon S3 allows at most 10,000 parts per
upload. The part size therefore starts at 5 MiB and doubles every 500 parts, up to 1 GiB, which is enough for the
5 TiB Amazon S3 object size limit. Each part is buffered in memory before it is uploaded, so the memory used per open
stream grows with the amount of data written: it stays at 5 MiB for files up to about 2.4 GiB, at 10 MiB up to about
7.3 GiB, and below 100 MiB for files up to about 150 GiB.

If a multipart upload fails, or more data is written than fits into 10,000 parts, the upload is aborted and the stream
is closed. An upload is only completed or aborted when the stream is closed, so always close streams (for example
with try-with-resources). It is good practice to also add a
[lifecycle rule that aborts incomplete multipart uploads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
to the bucket, which cleans up after streams that were never closed, or after processes that were killed during an
upload.
