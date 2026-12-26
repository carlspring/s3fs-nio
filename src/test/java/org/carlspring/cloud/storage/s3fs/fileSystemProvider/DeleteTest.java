package org.carlspring.cloud.storage.s3fs.fileSystemProvider;

import org.carlspring.cloud.storage.s3fs.S3FileSystem;
import org.carlspring.cloud.storage.s3fs.S3FileSystemProvider;
import org.carlspring.cloud.storage.s3fs.S3Path;
import org.carlspring.cloud.storage.s3fs.S3UnitTestBase;
import org.carlspring.cloud.storage.s3fs.cache.S3FileAttributesCache;
import org.carlspring.cloud.storage.s3fs.util.MockBucket;
import org.carlspring.cloud.storage.s3fs.util.S3ClientMock;
import org.carlspring.cloud.storage.s3fs.util.S3EndpointConstant;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.S3Error;
import static org.carlspring.cloud.storage.s3fs.S3Factory.ACCESS_KEY;
import static org.carlspring.cloud.storage.s3fs.S3Factory.SECRET_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class DeleteTest
        extends S3UnitTestBase
{


    @BeforeEach
    public void setup()
            throws IOException
    {
        s3fsProvider = getS3fsProvider();
        fileSystem = s3fsProvider.newFileSystem(S3EndpointConstant.S3_GLOBAL_URI_TEST, null);
    }

    @AfterEach
    public void resetClientMock()
    {
        // The client mock is a shared static spy - drop any stubbing/recorded invocations made by a test.
        reset(S3MockFactory.getS3ClientMock());
    }

    @Test
    void deleteFolder()
            throws IOException
    {
        // fixtures
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket("bucketA")
              .dir("dir")
              .file("dir/file")
              .dir("subDir")
              .file("dir/subDir/subFile");

        // act
        S3FileSystem s3FileSystem = createNewS3FileSystem();

        Path file = s3FileSystem.getPath("/bucketA/dir");
        s3fsProvider.delete(file);

        // assertions
        assertTrue(Files.notExists(file));
        assertTrue(Files.notExists(s3FileSystem.getPath("/bucketA/dir/subDir")));
        assertTrue(Files.notExists(s3FileSystem.getPath("/bucketA/dir/file")));
        assertTrue(Files.notExists(s3FileSystem.getPath("/bucketA/dir/subDir/subFile")));
    }

    @Test
    void deleteFile()
            throws IOException
    {
        // fixtures
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket("bucketA")
              .dir("dir")
              .file("dir/file");

        // act
        Path file = createNewS3FileSystem().getPath("/bucketA/dir/file");
        s3fsProvider.delete(file);

        // assertions
        assertTrue(Files.notExists(createNewS3FileSystem().getPath("/bucketA/dir/file")));
    }

    @Test
    void deleteEmptyDirectory()
            throws IOException
    {
        // fixtures
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket("bucketA").dir("dir");
        Path base = s3fsProvider.newFileSystem(URI.create("s3://endpoint1/"),
                                               ImmutableMap.<String, Object>builder().put(ACCESS_KEY, "access_key")
                                                                                     .put(SECRET_KEY, "secret_key")
                                                                                     .build()).getPath("/bucketA/dir");

        // act
        s3fsProvider.delete(base);

        // assert
        assertTrue(Files.notExists(base));
    }

    @Test
    void deleteFileNotExists()
            throws IOException
    {
        // create and start a ListAppender
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();

        Logger testLogger = (Logger) LoggerFactory.getLogger(S3FileSystemProvider.class);
        testLogger.addAppender(appender);

        // fixtures
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket("bucketA").dir("dir");
        Path file = createNewS3FileSystem().getPath("/bucketA/dir/file");
        s3fsProvider.delete(file);

        // JUnit assertions
        List<ILoggingEvent> logsList = appender.list;
        assertTrue(logsList.get(0).getMessage().contains(" was skipped because the path was not found."));
    }

    @ParameterizedTest
    @CsvSource({ "999, 2",     // 1000 paths (incl. dir) -> 500 + 500
                 "1000, 3",    // 1001 paths -> 500 + 500 + 1
                 "1001, 3",    // 1002 paths -> 500 + 500 + 2
                 "2500, 6" })  // 2501 paths -> 5 x 500 + 1
    void deleteFolderWithManyEntries(final int numberOfFiles,
                                     final int expectedRequests)
            throws IOException
    {
        // fixtures
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        MockBucket bucket = client.bucket("bucketA").dir("dir");
        for (int i = 0; i < numberOfFiles; i++)
        {
            bucket.file("dir/file-" + i);
        }

        clearInvocations(client);

        // act
        S3FileSystem s3FileSystem = createNewS3FileSystem();
        Path dir = s3FileSystem.getPath("/bucketA/dir");
        s3fsProvider.delete(dir);

        // assertions
        assertFalse(Files.exists(bucket.resolve("dir/")), "Directory marker dir/ was not deleted");
        for (int i = 0; i < numberOfFiles; i++)
        {
            String key = "dir/file-" + i;
            assertFalse(Files.exists(bucket.resolve(key)), "Object " + key + " was not deleted");
        }

        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        verify(client, times(expectedRequests)).deleteObjects(captor.capture());
        for (DeleteObjectsRequest request : captor.getAllValues())
        {
            int keys = request.delete().objects().size();
            assertTrue(keys <= 1000, "DeleteObjects request contained " + keys + " keys (max 1000)");
            assertEquals(Boolean.TRUE, request.delete().quiet(), "DeleteObjects request should be quiet");
        }
    }

    @Test
    void deleteNestedFoldersAcrossBatchesDeletesChildrenBeforeParents()
            throws IOException
    {
        // fixtures: 3 sub-directories with 300 files each (904 paths), so the children of dir/sub-1 are split
        // between the first and the second DeleteObjects request.
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        MockBucket bucket = client.bucket("bucketA").dir("dir");
        for (int i = 0; i < 3; i++)
        {
            bucket.dir("dir/sub-" + i);
            for (int j = 0; j < 300; j++)
            {
                bucket.file("dir/sub-" + i + "/file-" + j);
            }
        }

        clearInvocations(client);

        // act
        S3FileSystem s3FileSystem = createNewS3FileSystem();
        Path dir = s3FileSystem.getPath("/bucketA/dir");
        s3fsProvider.delete(dir);

        // assertions
        assertFalse(Files.exists(bucket.resolve("dir/")), "Directory marker dir/ was not deleted");
        for (int i = 0; i < 3; i++)
        {
            assertFalse(Files.exists(bucket.resolve("dir/sub-" + i + "/")), "dir/sub-" + i + "/ was not deleted");
            for (int j = 0; j < 300; j++)
            {
                String key = "dir/sub-" + i + "/file-" + j;
                assertFalse(Files.exists(bucket.resolve(key)), "Object " + key + " was not deleted");
            }
        }

        // The mock stores keys flat and cannot detect a parent being deleted before its children, so verify the
        // ordering directly: a parent must never be sent in an earlier request than any of its children.
        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        verify(client, times(2)).deleteObjects(captor.capture());
        List<DeleteObjectsRequest> requests = captor.getAllValues();

        Map<String, Integer> requestIndexByKey = new HashMap<>();
        for (int i = 0; i < requests.size(); i++)
        {
            for (ObjectIdentifier identifier : requests.get(i).delete().objects())
            {
                requestIndexByKey.put(stripTrailingSlashes(identifier.key()), i);
            }
        }

        for (Map.Entry<String, Integer> entry : requestIndexByKey.entrySet())
        {
            String key = entry.getKey();
            int lastSlash = key.lastIndexOf('/');
            if (lastSlash < 0)
            {
                continue;
            }

            String parent = key.substring(0, lastSlash);
            Integer parentIndex = requestIndexByKey.get(parent);
            assertTrue(parentIndex != null && parentIndex >= entry.getValue(),
                       "Parent " + parent + " was deleted in request " + parentIndex + " before its child " + key +
                       " in request " + entry.getValue());
        }
    }

    @Test
    void deleteFolderReportsPerKeyErrors()
            throws IOException
    {
        // fixtures: 600 files + dir = 601 paths -> 2 batches.
        S3ClientMock client = S3MockFactory.getS3ClientMock();
        MockBucket bucket = client.bucket("bucketA").dir("dir");
        for (int i = 0; i < 600; i++)
        {
            bucket.file("dir/file-" + i);
        }

        S3Error error = S3Error.builder()
                               .key("dir/file-0")
                               .code("AccessDenied")
                               .message("Access Denied")
                               .build();
        doReturn(DeleteObjectsResponse.builder().errors(error).build()).when(client)
                                                                       .deleteObjects(any(DeleteObjectsRequest.class));

        // Populate the attribute cache for every path.
        S3FileSystem s3FileSystem = createNewS3FileSystem();
        S3FileAttributesCache cache = s3FileSystem.getFileAttributesCache();
        Path dir = s3FileSystem.getPath("/bucketA/dir");
        assertTrue(Files.exists(dir));
        assertTrue(cache.contains((S3Path) dir, BasicFileAttributes.class));
        for (int i = 0; i < 600; i++)
        {
            S3Path path = (S3Path) s3FileSystem.getPath("/bucketA/dir/file-" + i);
            assertTrue(Files.exists(path));
            assertTrue(cache.contains(path, BasicFileAttributes.class), "Cache was not populated for " + path);
        }

        // act
        IOException e = assertThrows(IOException.class, () -> s3fsProvider.delete(dir));

        // assertions
        assertTrue(e.getMessage().contains("dir/file-0"), e.getMessage());
        assertTrue(e.getMessage().contains("AccessDenied"), e.getMessage());

        // The first batch failed, so the second one must never have been sent.
        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        verify(client, times(1)).deleteObjects(captor.capture());

        // The cache entries of every path in the failed batch must have been invalidated.
        List<ObjectIdentifier> identifiers = captor.getValue().delete().objects();
        assertEquals(1000, identifiers.size());
        for (ObjectIdentifier identifier : identifiers)
        {
            if (identifier.key().endsWith("/"))
            {
                continue;
            }

            S3Path path = (S3Path) s3FileSystem.getPath("/bucketA/" + identifier.key());
            assertFalse(cache.contains(path, BasicFileAttributes.class), "Cache still holds an entry for " + path);
        }
    }

    private static String stripTrailingSlashes(String key)
    {
        String result = key;
        while (result.endsWith("/"))
        {
            result = result.substring(0, result.length() - 1);
        }

        return result;
    }

    /**
     * create a new file system for s3 scheme with fake credentials
     * and global endpoint
     *
     * @return FileSystem
     * @throws IOException
     */
    private S3FileSystem createNewS3FileSystem()
            throws IOException
    {
        try
        {
            return s3fsProvider.getFileSystem(S3EndpointConstant.S3_GLOBAL_URI_TEST);
        }
        catch (FileSystemNotFoundException e)
        {
            return (S3FileSystem) FileSystems.newFileSystem(S3EndpointConstant.S3_GLOBAL_URI_TEST, null);
        }
    }

}
