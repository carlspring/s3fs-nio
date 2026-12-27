package org.carlspring.cloud.storage.s3fs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.carlspring.cloud.storage.s3fs.cache.S3FileAttributesCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.utils.StringUtils;
import static java.util.Objects.requireNonNull;
import static software.amazon.awssdk.http.Header.CONTENT_TYPE;

/**
 * Writes data directly into an S3 Client object.
 */
public final class S3OutputStream
        extends OutputStream
{

    private static final Logger LOGGER = LoggerFactory.getLogger(S3OutputStream.class);

    /**
     * Minimum part size of a part in a multipart upload: 5 MiB.
     *
     * @see <a href="https://docs.aws.amazon.com/AmazonS3/latest/dev/qfacts.html">Amazon S3 multipart upload limits</a>
     */
    protected static final int MIN_UPLOAD_PART_SIZE = 5 << 20;

    /**
     * Maximum number of parts that may comprise a multipart upload: 10,000.
     *
     * @see <a href="https://docs.aws.amazon.com/AmazonS3/latest/dev/qfacts.html">Amazon S3 multipart upload limits</a>
     */
    protected static final int MAX_ALLOWED_UPLOAD_PARTS = 10_000;

    /**
     * Upper bound for the part size this stream buffers in memory: 1 GiB.
     * <p>
     * Amazon S3 allows parts of up to 5 GiB, but the buffer is a {@code byte[]}, so it has to stay well below
     * {@link Integer#MAX_VALUE}.
     */
    protected static final int MAX_UPLOAD_PART_SIZE = 1 << 30;

    /**
     * Number of parts after which the part size doubles.
     * <p>
     * With a 5 MiB start, doubling every 500 parts up to {@link #MAX_UPLOAD_PART_SIZE} gives a capacity of roughly
     * 6.5 TiB over 10,000 parts, which covers the 5 TiB Amazon S3 object size limit. The buffer stays at about 0.2% of
     * the data written so far.
     */
    protected static final int PARTS_PER_PART_SIZE_STEP = 500;

    /**
     * S3 Client API implementation to use.
     */
    private final S3Client s3Client;

    /**
     * ID of the S3 object to store data into.
     */
    private final S3ObjectId objectId;

    /**
     * Amazon S3 storage class to apply to the newly created S3 object, if any.
     */
    private final StorageClass storageClass;

    /**
     * User metadata that will be attached to the stored S3 object.
     */
    private final Map<String, String> metadata;

    /**
     * Value of the {@code Content-Type} header of the stored S3 object, if any.
     */
    private final String contentType;

    /**
     * Decides how large each part of a multipart upload is.
     */
    private final PartSizePolicy partSizePolicy;

    /**
     * File attribute cache
     */
    private final S3FileAttributesCache fileAttributesCache;

    /**
     * Indicates if the stream has been closed.
     */
    private volatile AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Internal buffer. May be {@code null} if no bytes are buffered.
     */
    private byte[] buffer;

    /**
     * Number of bytes that are currently stored in the internal buffer. If {@code 0}, then {@code buffer} may also be
     * {@code null}.
     */
    private int bufferSize;

    /**
     * If a multipart upload is in progress, holds the ID for it, {@code null} otherwise.
     */
    private String uploadId;

    /**
     * If a multipart upload is in progress, holds the ETags of the uploaded parts, {@code null} otherwise.
     */
    private List<String> partETags;

    private final String requestCacheControlHeader;

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * No special object metadata or storage class will be attached to the object.
     *
     * @param s3Client S3 ClientAPI implementation to use
     * @param objectId ID of the S3 object to store data into
     * @throws NullPointerException if at least one parameter is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId)
    {
        this(s3Client, objectId, null, new HashMap<>(), "", new S3FileAttributesCache(S3Factory.CACHE_ATTRIBUTES_TTL_DEFAULT, S3Factory.CACHE_ATTRIBUTES_SIZE_DEFAULT));
    }

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * No special object metadata will be attached to the object.
     *
     * @param s3Client     S3 ClientAPI implementation to use
     * @param objectId     ID of the S3 object to store data into
     * @param storageClass S3 Clientstorage class to apply to the newly created S3 object, if any
     * @throws NullPointerException if at least one parameter except {@code storageClass} is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId,
                          final StorageClass storageClass)
    {
        this(s3Client, objectId, storageClass, new HashMap<>(), "");
    }

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * The given {@code metadata} will be attached to the written object. No special storage class will be set for the
     * object.
     *
     * @param s3Client S3 ClientAPI to use
     * @param objectId ID of the S3 object to store data into
     * @param metadata metadata to attach to the written object
     * @throws NullPointerException if at least one parameter except {@code storageClass} is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId,
                          final Map<String, String> metadata)
    {
        this(s3Client, objectId, null, metadata, "", new S3FileAttributesCache(S3Factory.CACHE_ATTRIBUTES_TTL_DEFAULT, S3Factory.CACHE_ATTRIBUTES_SIZE_DEFAULT));
    }

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * The given {@code metadata} will be attached to the written object.
     *
     * @param s3Client     S3 ClientAPI to use
     * @param objectId     ID of the S3 object to store data into
     * @param storageClass S3 Client storage class to apply to the newly created S3 object, if any
     * @param metadata     metadata to attach to the written object
     * @throws NullPointerException if at least one parameter except {@code storageClass} is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId,
                          final StorageClass storageClass,
                          final Map<String, String> metadata)
    {
        this(s3Client, objectId, storageClass, metadata, "", new S3FileAttributesCache(S3Factory.CACHE_ATTRIBUTES_TTL_DEFAULT, S3Factory.CACHE_ATTRIBUTES_SIZE_DEFAULT));
    }

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * The given {@code metadata} will be attached to the written object.
     *
     * @param s3Client     S3 ClientAPI to use
     * @param objectId     ID of the S3 object to store data into
     * @param storageClass S3 Client storage class to apply to the newly created S3 object, if any
     * @param metadata     metadata to attach to the written object
     * @param requestCacheControlHeader Controls
     * @throws NullPointerException if at least one parameter except {@code storageClass} is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId,
                          final StorageClass storageClass,
                          final Map<String, String> metadata,
                          final String requestCacheControlHeader)
    {
        this(s3Client, objectId, storageClass, metadata, requestCacheControlHeader, new S3FileAttributesCache(S3Factory.CACHE_ATTRIBUTES_TTL_DEFAULT, S3Factory.CACHE_ATTRIBUTES_SIZE_DEFAULT));
    }

    /**
     * Creates a new {@code S3OutputStream} that writes data directly into the S3 object with the given {@code objectId}.
     * The given {@code metadata} will be attached to the written object.
     *
     * @param s3Client     S3 ClientAPI to use
     * @param objectId     ID of the S3 object to store data into
     * @param storageClass S3 Client storage class to apply to the newly created S3 object, if any
     * @param metadata     metadata to attach to the written object. A {@code Content-Type} entry is sent as the
     *                     {@code Content-Type} header of the object, not as user metadata.
     * @param requestCacheControlHeader value of the {@code Cache-Control} header of the object; not sent if empty
     * @throws NullPointerException if at least one parameter except {@code storageClass} is {@code null}
     */
    public S3OutputStream(final S3Client s3Client,
                          final S3ObjectId objectId,
                          final StorageClass storageClass,
                          final Map<String, String> metadata,
                          final String requestCacheControlHeader,
                          final S3FileAttributesCache fileAttributesCache)
    {
        this(s3Client, objectId, storageClass, metadata, requestCacheControlHeader, fileAttributesCache,
             PartSizePolicy.DEFAULT);
    }

    // package-private so that tests can use small part sizes.
    S3OutputStream(final S3Client s3Client,
                   final S3ObjectId objectId,
                   final StorageClass storageClass,
                   final Map<String, String> metadata,
                   final String requestCacheControlHeader,
                   final S3FileAttributesCache fileAttributesCache,
                   final PartSizePolicy partSizePolicy)
    {
        this.s3Client = requireNonNull(s3Client);
        this.objectId = requireNonNull(objectId);
        this.storageClass = storageClass;
        this.metadata = new HashMap<>(metadata);
        // Content-Type is a standard header, not user metadata. Sending it as metadata would create
        // an "x-amz-meta-content-type" entry instead of setting the header.
        this.contentType = removeIgnoringCase(this.metadata, CONTENT_TYPE);
        this.requestCacheControlHeader = requestCacheControlHeader;
        this.fileAttributesCache = fileAttributesCache;
        this.partSizePolicy = requireNonNull(partSizePolicy);
    }

    //protected for testing purposes
    protected void setPartETags(final List<String> partETags)
    {
        this.partETags = partETags;
    }

    @Override
    public void write(final int bytes)
            throws IOException
    {
        write(new byte[]{ (byte) bytes });
    }

    @Override
    public void write(byte[] bytes) throws IOException
    {
        write(bytes, 0, bytes.length);
    }

    @Override
    public void write(final byte[] bytes,
                      final int offset,
                      final int length)
            throws IOException
    {

        if (closed.get())
        {
            throw new StreamAlreadyClosedException();
        }

        if ((offset < 0) || (offset > bytes.length) || (length < 0) || ((offset + length) > bytes.length) ||
            ((offset + length) < 0))
        {
            throw new IndexOutOfBoundsException();
        }

        if (length == 0)
        {
            return;
        }

        synchronized (this)
        {
            if (closed.get())
            {
                throw new StreamAlreadyClosedException();
            }

            final int partNumber = partETags == null ? 1 : partETags.size() + 1;
            final int maxParts = partSizePolicy.getMaxParts();
            if (partNumber > maxParts)
            {
                failUpload("Maximum number of upload parts reached");
            }

            final int partSize = partSizePolicy.partSize(partNumber);
            final long pending = (long) bufferSize + (long) length;

            // The last allowed part is only uploaded by close(), because there is no part to put any further
            // data into once it has been sent.
            if (pending >= partSize && partNumber < maxParts)
            {
                uploadPart(pending, bufferCombinedWith(bytes, offset, length));
                bufferSize = 0;
            }
            else
            {
                if (pending > partSize)
                {
                    failUpload("Unable to write more than the maximum object size supported by " +
                               maxParts + " upload parts to " + objectId);
                }

                if (buffer == null || buffer.length < partSize)
                {
                    buffer = buffer == null ? new byte[partSize] : Arrays.copyOf(buffer, partSize);
                }

                System.arraycopy(bytes, offset, buffer, bufferSize, length);
                bufferSize += length;
            }
        }
    }

    /**
     * @return True if the stream has been closed, false if the stream is still open.
     */
    public boolean isClosed()
    {
        return this.closed.get();
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed.get())
        {
            return;
        }

        synchronized (this)
        {
            if (closed.get())
            {
                return;
            }

            try
            {
                if (uploadId == null)
                {
                    putObject(bufferSize, bufferAsStream());
                }
                else
                {
                    // Every multipart upload has at least one part by now, so an empty trailing part is not needed.
                    if (bufferSize > 0)
                    {
                        uploadPart(bufferSize, bufferAsStream());
                    }

                    completeMultipartUpload();
                }
            }
            finally
            {
                // A failed close cannot be retried meaningfully, so the stream is closed either way and any
                // multipart upload that was not completed is aborted rather than left behind in the bucket.
                closed.set(true);
                buffer = null;
                bufferSize = 0;

                if (uploadId != null)
                {
                    abortMultipartUpload();
                }

                invalidateAttributeCache();
            }
        }
    }

    /**
     * Closes the stream, aborts the multipart upload (if any) and throws an {@link IOException}.
     */
    private void failUpload(final String message)
            throws IOException
    {
        closed.set(true);
        buffer = null;
        bufferSize = 0;

        if (uploadId != null)
        {
            abortMultipartUpload();
        }

        throw new IOException(message);
    }

    @Override
    public void flush() throws IOException
    {
        invalidateAttributeCache();
    }

    private void invalidateAttributeCache()
    {
        fileAttributesCache.invalidate(S3FileAttributesCache.generateCacheKey(objectId, BasicFileAttributes.class));
        fileAttributesCache.invalidate(S3FileAttributesCache.generateCacheKey(objectId, PosixFileAttributes.class));
    }

    /**
     * Creates a multipart upload and gets the upload id.
     *
     * @return The upload identifier.
     * @throws IOException if S3 client couldn't be contacted for a response, or the client couldn't parse
     *                     the response from S3.
     */
    private CreateMultipartUploadResponse createMultipartUpload()
            throws IOException
    {
        final CreateMultipartUploadRequest.Builder requestBuilder =
                CreateMultipartUploadRequest.builder()
                                            .bucket(objectId.getBucket())
                                            .key(objectId.getKey())
                                            .metadata(metadata);

        if (contentType != null)
        {
            requestBuilder.contentType(contentType);
        }

        if (StringUtils.isNotBlank(requestCacheControlHeader))
        {
            requestBuilder.cacheControl(requestCacheControlHeader);
        }

        if (storageClass != null)
        {
            requestBuilder.storageClass(storageClass.toString());
        }

        try
        {
            return s3Client.createMultipartUpload(requestBuilder.build());
        }
        catch (final SdkException e)
        {
            // S3 client couldn't be contacted for a response, or the client couldn't parse the response from S3.
            throw new IOException("Failed to create S3 client multipart upload", e);
        }
    }

    private void uploadPart(final long contentLength,
                            final InputStream content)
            throws IOException
    {

        if (uploadId == null)
        {
            uploadId = createMultipartUpload().uploadId();
            if (uploadId == null)
            {
                throw new IOException("Failed to get a valid multipart upload ID from S3 Client");
            }

            partETags = new ArrayList<>();
        }

        final int partNumber = partETags.size() + 1;

        final UploadPartRequest request = UploadPartRequest.builder()
                                                           .bucket(objectId.getBucket())
                                                           .key(objectId.getKey())
                                                           .uploadId(uploadId)
                                                           .partNumber(partNumber)
                                                           .contentLength(contentLength)
                                                           .build();

        LOGGER.debug("Uploading part {} with length {} for {} ", partNumber, contentLength, objectId);

        boolean success = false;
        try
        {
            final RequestBody requestBody = RequestBody.fromInputStream(content, contentLength);
            final String partETag = s3Client.uploadPart(request, requestBody).eTag();
            LOGGER.debug("Uploaded part {} with length {} for {}", partETag, contentLength, objectId);
            partETags.add(partETag);

            success = true;
        }
        catch (final SdkException e)
        {
            throw new IOException("Failed to upload multipart data to S3 Client", e);
        }
        finally
        {
            if (!success)
            {
                closed.set(true);
                abortMultipartUpload();
            }
        }
    }

    private void abortMultipartUpload()
    {
        LOGGER.debug("Aborting multipart upload {} for {}", uploadId, objectId);
        try
        {
            final AbortMultipartUploadRequest request = AbortMultipartUploadRequest.builder()
                                                                                   .bucket(objectId.getBucket())
                                                                                   .key(objectId.getKey())
                                                                                   .uploadId(uploadId)
                                                                                   .build();

            s3Client.abortMultipartUpload(request);
        }
        catch (final SdkException e)
        {
            LOGGER.warn("Failed to abort multipart upload {}: {}", uploadId, e.getMessage());
        }
        finally
        {
            // Retrying would not help; a lifecycle rule has to clean up after a failed abort.
            uploadId = null;
            partETags = null;
        }
    }

    /**
     * Calls completeMultipartUpload operation to tell S3 to merge all uploaded part and finish the multipart operation.
     *
     * @throws IOException if failed to complete S3 Client multipart upload.
     */
    private void completeMultipartUpload()
            throws IOException
    {
        final int partCount = partETags.size();
        LOGGER.debug("Completing upload to {} consisting of {} parts", objectId, partCount);

        try
        {

            final Collection<CompletedPart> parts = buildParts(partETags);
            final CompletedMultipartUpload completedMultipartUpload = CompletedMultipartUpload.builder()
                                                                                              .parts(parts)
                                                                                              .build();
            final CompleteMultipartUploadRequest request =
                    CompleteMultipartUploadRequest.builder()
                                                  .bucket(objectId.getBucket())
                                                  .key(objectId.getKey())
                                                  .uploadId(uploadId)
                                                  .multipartUpload(completedMultipartUpload)
                                                  .build();

            s3Client.completeMultipartUpload(request);
        }
        catch (final SdkException e)
        {
            throw new IOException("Failed to complete S3 Client multipart upload", e);
        }

        LOGGER.debug("Completed upload to {} consisting of {} parts", objectId, partCount);

        uploadId = null;
        partETags = null;
    }

    private Collection<CompletedPart> buildParts(final List<String> partETags)
    {
        final AtomicInteger counter = new AtomicInteger(1);
        return partETags.stream()
                        .map(eTag -> CompletedPart.builder().partNumber(counter.getAndIncrement()).eTag(eTag).build())
                        .collect(Collectors.toList());
    }

    private void putObject(final long contentLength,
                           final InputStream content)
            throws IOException
    {
        final PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
                                                                        .bucket(objectId.getBucket())
                                                                        .key(objectId.getKey())
                                                                        .contentLength(contentLength)
                                                                        .contentType(contentType)
                                                                        .metadata(metadata);

        if (StringUtils.isNotBlank(requestCacheControlHeader))
        {
            requestBuilder.cacheControl(requestCacheControlHeader);
        }

        if (storageClass != null)
        {
            requestBuilder.storageClass(storageClass);
        }

        try
        {
            final RequestBody requestBody = RequestBody.fromInputStream(content, contentLength);
            s3Client.putObject(requestBuilder.build(), requestBody);
        }
        catch (final SdkException e)
        {
            throw new IOException("Failed to put data into S3 Client object", e);
        }
    }

    private InputStream bufferAsStream()
    {
        if (bufferSize > 0)
        {
            return new ByteArrayInputStream(buffer, 0, bufferSize);
        }

        return new InputStream()
        {
            @Override
            public int read()
            {
                return -1;
            }
        };
    }

    private InputStream bufferCombinedWith(final byte[] bytes,
                                           final int offset,
                                           final int length)
    {
        final ByteArrayInputStream stream = new ByteArrayInputStream(bytes, offset, length);
        if (bufferSize < 1)
        {
            return stream;
        }

        return new SequenceInputStream(new ByteArrayInputStream(buffer, 0, bufferSize), stream);
    }

    private static String removeIgnoringCase(final Map<String, String> map,
                                             final String key)
    {
        String value = null;
        for (final Iterator<Map.Entry<String, String>> it = map.entrySet().iterator(); it.hasNext(); )
        {
            final Map.Entry<String, String> entry = it.next();
            if (key.equalsIgnoreCase(entry.getKey()))
            {
                value = entry.getValue();
                it.remove();
            }
        }

        return value;
    }

    /**
     * Decides the size of each part of a multipart upload.
     * <p>
     * The total size of the data written to the stream is not known up front, and Amazon S3 allows at most
     * {@link #MAX_ALLOWED_UPLOAD_PARTS} parts. To support large objects without buffering large parts for small
     * objects, the part size starts at {@code minPartSize} and doubles every {@code partsPerStep} parts, up to
     * {@code maxPartSize}.
     */
    static final class PartSizePolicy
    {

        static final PartSizePolicy DEFAULT = new PartSizePolicy(MIN_UPLOAD_PART_SIZE,
                                                                 MAX_UPLOAD_PART_SIZE,
                                                                 PARTS_PER_PART_SIZE_STEP,
                                                                 MAX_ALLOWED_UPLOAD_PARTS);

        private final int minPartSize;

        private final int maxPartSize;

        private final int partsPerStep;

        private final int maxParts;

        PartSizePolicy(final int minPartSize,
                       final int maxPartSize,
                       final int partsPerStep,
                       final int maxParts)
        {
            if (minPartSize < 1 || maxPartSize < minPartSize || partsPerStep < 1 || maxParts < 1)
            {
                throw new IllegalArgumentException("Invalid part size policy");
            }

            this.minPartSize = minPartSize;
            this.maxPartSize = maxPartSize;
            this.partsPerStep = partsPerStep;
            this.maxParts = maxParts;
        }

        /**
         * @param partNumber 1-based part number
         * @return the size of the given part; only the last part of an upload may be smaller.
         */
        int partSize(final int partNumber)
        {
            final int step = Math.min((partNumber - 1) / partsPerStep, 31);
            return (int) Math.min((long) minPartSize << step, maxPartSize);
        }

        int getMaxParts()
        {
            return maxParts;
        }

    }

    public static class StreamAlreadyClosedException extends IOException
    {
        public StreamAlreadyClosedException() {
            super("Stream has already been closed.");
        }
    }

}
