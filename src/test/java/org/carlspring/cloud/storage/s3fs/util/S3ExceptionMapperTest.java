package org.carlspring.cloud.storage.s3fs.util;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ExceptionMapperTest
{

    private static final String PATH = "bucket/some/key";

    @Test
    void notFoundIsMappedToNoSuchFileException()
    {
        final SdkException cause = NoSuchKeyException.builder().message("Not Found").statusCode(404).build();

        final IOException result = S3ExceptionMapper.toIOException(cause, PATH);

        final NoSuchFileException exception = assertInstanceOf(NoSuchFileException.class, result);
        assertEquals(PATH, exception.getFile());
        assertSame(cause, exception.getCause());
    }

    @Test
    void noSuchBucketIsMappedToNoSuchFileException()
    {
        final SdkException cause = NoSuchBucketException.builder().message("The specified bucket does not exist").build();

        final IOException result = S3ExceptionMapper.toIOException(cause, PATH);

        final NoSuchFileException exception = assertInstanceOf(NoSuchFileException.class, result);
        assertEquals(PATH, exception.getFile());
        assertSame(cause, exception.getCause());
    }

    @Test
    void forbiddenIsMappedToAccessDeniedException()
    {
        final SdkException cause = S3Exception.builder().message("Access Denied").statusCode(403).build();

        final IOException result = S3ExceptionMapper.toIOException(cause, PATH);

        final AccessDeniedException exception = assertInstanceOf(AccessDeniedException.class, result);
        assertEquals(PATH, exception.getFile());
        assertTrue(exception.getReason().contains("Access Denied"));
        assertSame(cause, exception.getCause());
    }

    @Test
    void otherServiceErrorsAreMappedToFileSystemException()
    {
        for (final int statusCode : new int[]{ 400, 409, 500, 503 })
        {
            final AwsServiceException cause = S3Exception.builder().message("Failure").statusCode(statusCode).build();

            final IOException result = S3ExceptionMapper.toIOException(cause, PATH);

            final FileSystemException exception = assertInstanceOf(FileSystemException.class, result);
            assertFalse(exception instanceof NoSuchFileException);
            assertFalse(exception instanceof AccessDeniedException);
            assertEquals(PATH, exception.getFile());
            assertTrue(exception.getReason().contains("Failure"));
            assertSame(cause, exception.getCause());
        }
    }

    @Test
    void clientErrorsAreMappedToFileSystemException()
    {
        final SdkClientException cause = SdkClientException.create("Unable to execute HTTP request");

        final IOException result = S3ExceptionMapper.toIOException(cause, PATH);

        final FileSystemException exception = assertInstanceOf(FileSystemException.class, result);
        assertFalse(exception instanceof NoSuchFileException);
        assertFalse(exception instanceof AccessDeniedException);
        assertEquals(PATH, exception.getFile());
        assertTrue(exception.getReason().contains("Unable to execute HTTP request"));
        assertSame(cause, exception.getCause());
    }

}
