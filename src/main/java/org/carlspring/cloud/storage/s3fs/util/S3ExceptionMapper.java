package org.carlspring.cloud.storage.s3fs.util;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import static software.amazon.awssdk.http.HttpStatusCode.FORBIDDEN;
import static software.amazon.awssdk.http.HttpStatusCode.NOT_FOUND;

/**
 * Maps exceptions thrown by the AWS SDK to the appropriate {@link java.nio.file} exceptions.
 * <p>
 * The mapping is as follows:
 * <ul>
 *     <li>HTTP 404 (service error), {@link NoSuchKeyException}, {@link NoSuchBucketException} -
 *     {@link NoSuchFileException}</li>
 *     <li>HTTP 403 (service error) - {@link AccessDeniedException}</li>
 *     <li>Any other service error (e.g. 400, 409, 500, 503) - {@link FileSystemException}</li>
 *     <li>Client side errors (e.g. network failures, timeouts, credential errors) - {@link FileSystemException}</li>
 * </ul>
 * The original {@link SdkException} is always attached as the cause of the returned exception.
 */
public final class S3ExceptionMapper
{

    private S3ExceptionMapper()
    {
    }

    /**
     * Converts the given {@link SdkException} into the appropriate {@link IOException}.
     *
     * @param e    the exception thrown by the AWS SDK, mandatory not null.
     * @param path the path (usually <code>bucket/key</code>) the failed operation was performed on.
     * @return the mapped {@link IOException} with the original exception as the cause (never null).
     */
    public static IOException toIOException(final SdkException e,
                                            final String path)
    {
        final String reason = e.getMessage();

        final FileSystemException result;
        if (e instanceof NoSuchKeyException ||
            e instanceof NoSuchBucketException ||
            (e instanceof AwsServiceException && ((AwsServiceException) e).statusCode() == NOT_FOUND))
        {
            result = new NoSuchFileException(path, null, reason);
        }
        else if (e instanceof AwsServiceException && ((AwsServiceException) e).statusCode() == FORBIDDEN)
        {
            result = new AccessDeniedException(path, null, reason);
        }
        else
        {
            result = new FileSystemException(path, null, reason);
        }

        result.initCause(e);

        return result;
    }

}
