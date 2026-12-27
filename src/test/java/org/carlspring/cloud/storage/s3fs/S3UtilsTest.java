package org.carlspring.cloud.storage.s3fs;

import org.carlspring.cloud.storage.s3fs.util.S3ClientMock;
import org.carlspring.cloud.storage.s3fs.util.S3EndpointConstant;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;
import org.carlspring.cloud.storage.s3fs.util.S3Utils;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardOpenOption;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.GetObjectAclRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static software.amazon.awssdk.http.HttpStatusCode.INTERNAL_SERVER_ERROR;

class S3UtilsTest
        extends S3UnitTestBase
{


    @BeforeEach
    public void setup()
            throws IOException
    {
        fileSystem = FileSystems.newFileSystem(S3EndpointConstant.S3_GLOBAL_URI_TEST, null);

        final S3ClientMock client = S3MockFactory.getS3ClientMock();

        client.bucket("bucket");
    }

    @AfterEach
    public void resetStubs()
    {
        // The S3ClientMock is a shared Mockito spy - make sure stubbed failures do not leak into other tests.
        reset(S3MockFactory.getS3ClientMock());
    }

    @Test
    void getS3Object()
            throws IOException
    {
        final S3Path root = (S3Path) fileSystem.getPath("/bucket");
        final S3Path file1 = (S3Path) root.resolve("file1");

        final String contentString = "Some content String";

        final OutputStream outputStream = Files.newOutputStream(file1, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        outputStream.write(contentString.getBytes());
        outputStream.close();

        final S3Object file1Object = getS3Object(file1);

        assertNull(file1Object.eTag());
        assertEquals("file1", file1Object.key());
        assertNotNull(file1Object.lastModified());

        // The owner is only resolved for Posix attributes - getS3Object must not issue a GetObjectAcl request.
        assertNull(file1Object.owner());
        assertEquals(19, file1Object.size());
        verify(S3MockFactory.getS3ClientMock(), never()).getObjectAcl(any(GetObjectAclRequest.class));
    }

    @Test
    void getS3Object404()
    {
        final S3Path root = (S3Path) fileSystem.getPath("/bucket");
        final S3Path file1 = (S3Path) root.resolve("file1");

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(NoSuchFileException.class, () -> getS3Object(file1));

        assertNotNull(exception);
    }

    @Test
    void getS3PosixFileAttributesAcl500ThrowsIOException()
            throws IOException
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final AwsServiceException toBeThrown = S3Exception.builder().message("We messed up").statusCode(
                INTERNAL_SERVER_ERROR).build();

        GetObjectAclRequest request = GetObjectAclRequest.builder().bucket("bucket").key("file2").build();
        doThrow(toBeThrown).when(client).getObjectAcl(request);

        final S3Path root = (S3Path) fileSystem.getPath("/bucket");
        final S3Path file2 = (S3Path) root.resolve("file2");

        Files.createFile(file2);

        // We're expecting an IOException (but not a NoSuchFileException) to be thrown here
        final IOException exception = assertThrows(IOException.class,
                                                   () -> new S3Utils().getS3PosixFileAttributes(file2));

        assertFalse(exception instanceof NoSuchFileException);
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHead403ThrowsAccessDeniedException()
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final AwsServiceException toBeThrown = S3Exception.builder()
                                                          .message("Access Denied")
                                                          .statusCode(403)
                                                          .build();
        doThrow(toBeThrown).when(client).headObject(headRequest("file-head-403"));

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "file-head-403");

        final AccessDeniedException exception = assertThrows(AccessDeniedException.class, () -> getS3Object(path));

        assertEquals("bucket/file-head-403", exception.getFile());
        assertNotNull(exception.getReason());
        assertTrue(exception.getReason().contains("Access Denied"));
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHead404AndListing403ThrowsAccessDeniedException()
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final AwsServiceException toBeThrown = S3Exception.builder()
                                                          .message("Access Denied")
                                                          .statusCode(403)
                                                          .build();
        doThrow(toBeThrown).when(client).listObjectsV2(listRequestWithPrefix("dir-list-403/"));

        // HEAD returns a genuine 404 from the mock, as the object does not exist.
        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "dir-list-403");

        final AccessDeniedException exception = assertThrows(AccessDeniedException.class, () -> getS3Object(path));

        assertEquals("bucket/dir-list-403", exception.getFile());
        assertSame(toBeThrown, exception.getCause());
    }

    @ParameterizedTest
    @ValueSource(ints = { 400, 500, 503 })
    void getS3ObjectHeadServiceErrorThrowsIOException(final int statusCode)
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final AwsServiceException toBeThrown = S3Exception.builder()
                                                          .message("Service failure")
                                                          .statusCode(statusCode)
                                                          .build();
        doThrow(toBeThrown).when(client).headObject(headRequest("file-head-" + statusCode));

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "file-head-" + statusCode);

        final IOException exception = assertThrows(IOException.class, () -> getS3Object(path));

        assertFalse(exception instanceof NoSuchFileException);
        assertFalse(exception instanceof AccessDeniedException);
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHeadClientExceptionThrowsIOException()
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final SdkClientException toBeThrown = SdkClientException.create("Unable to execute HTTP request: timeout");
        doThrow(toBeThrown).when(client).headObject(headRequest("file-head-client-error"));

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "file-head-client-error");

        final IOException exception = assertThrows(IOException.class, () -> getS3Object(path));

        assertFalse(exception instanceof NoSuchFileException);
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHead404AndListingClientExceptionThrowsIOException()
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final SdkClientException toBeThrown = SdkClientException.create("Unable to execute HTTP request: timeout");
        doThrow(toBeThrown).when(client).listObjectsV2(listRequestWithPrefix("dir-list-client-error/"));

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "dir-list-client-error");

        final IOException exception = assertThrows(IOException.class, () -> getS3Object(path));

        assertFalse(exception instanceof NoSuchFileException);
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHead404AndListing503ThrowsIOException()
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final AwsServiceException toBeThrown = S3Exception.builder()
                                                          .message("Slow Down")
                                                          .statusCode(503)
                                                          .build();
        doThrow(toBeThrown).when(client).listObjectsV2(listRequestWithPrefix("dir-list-503/"));

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "dir-list-503");

        final IOException exception = assertThrows(IOException.class, () -> getS3Object(path));

        assertFalse(exception instanceof NoSuchFileException);
        assertSame(toBeThrown, exception.getCause());
    }

    @Test
    void getS3ObjectHead404AndEmptyListingThrowsNoSuchFileException()
    {
        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "does-not-exist");

        final NoSuchFileException exception = assertThrows(NoSuchFileException.class, () -> getS3Object(path));

        assertEquals("bucket/does-not-exist", exception.getFile());
    }

    @Test
    void getS3ObjectHead404AndNonEmptyListingReturnsFirstChild()
            throws IOException
    {
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket("bucket").file("virtual-dir/child", "content".getBytes());

        final S3Path path = (S3Path) fileSystem.getPath("/bucket", "virtual-dir");

        final S3Object object = getS3Object(path);

        assertEquals("virtual-dir/child", object.key());
    }

    public S3Object getS3Object(S3Path s3Path)
            throws IOException
    {
        return new S3Utils().getS3Object(s3Path);
    }

    private static HeadObjectRequest headRequest(final String key)
    {
        return HeadObjectRequest.builder().bucket("bucket").key(key).build();
    }

    private static ListObjectsV2Request listRequestWithPrefix(final String prefix)
    {
        return ArgumentMatchers.argThat(r -> r != null && "bucket".equals(r.bucket()) && prefix.equals(r.prefix()));
    }

}
