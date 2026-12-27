package org.carlspring.cloud.storage.s3fs;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.GetObjectAclRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAclResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for <a href="https://github.com/carlspring/s3fs-nio/issues/1056">#1056</a>:
 * continuation requests issued by {@link S3Iterator} must be identical to the first request
 * (same bucket, prefix, delimiter and maxKeys), only adding the continuation token.
 * <p>
 * The {@link S3Client} is mocked directly, because {@code S3ClientMock} does not faithfully
 * simulate S3 pagination.
 */
class S3IteratorPaginationTest
{

    private static final String BUCKET = "bucketA";

    private static final String PREFIX = "dir/";

    private static final String TOKEN = "token-page-2";

    private S3Client client;

    private S3FileSystem fileSystem;

    private S3FileStore fileStore;

    @BeforeEach
    void setUp()
    {
        client = mock(S3Client.class);

        // Common prefixes trigger S3Utils#getS3FileAttributes(), which issues headObject + getObjectAcl.
        // Stub them so no further listObjectsV2 calls are made (which would pollute the captured requests).
        when(client.headObject(any(HeadObjectRequest.class))).thenReturn(HeadObjectResponse.builder().build());
        when(client.getObjectAcl(any(GetObjectAclRequest.class))).thenReturn(GetObjectAclResponse.builder().build());

        fileSystem = new S3FileSystem(null, null, client, "mirror");
        fileStore = new S3FileStore(fileSystem, BUCKET);
    }

    @Test
    void continuationRequestKeepsDelimiterAndPrefix()
    {
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(invocation -> {
            ListObjectsV2Request request = invocation.getArgument(0);
            if (request.continuationToken() == null)
            {
                return page(PREFIX, true, TOKEN,
                            Arrays.asList("dir/sub1/"),
                            Arrays.asList("dir/a.txt"));
            }

            if (request.delimiter() == null)
            {
                // What S3 would return for a recursive (no delimiter) listing: deep keys under "dir/sub1/",
                // which was already returned as a common prefix on page 1.
                return page(PREFIX, false, null,
                            Arrays.asList(),
                            Arrays.asList("dir/sub1/deep1", "dir/sub1/deep2", "dir/sub2/x", "dir/b.txt"));
            }

            return page(PREFIX, false, null,
                        Arrays.asList("dir/sub2/"),
                        Arrays.asList("dir/b.txt"));
        });

        S3Iterator iterator = new S3Iterator(fileStore, PREFIX, false);
        List<String> keys = drain(iterator);

        List<ListObjectsV2Request> requests = captureListRequests();
        assertEquals(2, requests.size(), "Expected exactly two list requests, got: " + requests);

        ListObjectsV2Request first = requests.get(0);
        ListObjectsV2Request second = requests.get(1);

        assertEquals(BUCKET, first.bucket());
        assertEquals(PREFIX, first.prefix());
        assertEquals("/", first.delimiter());
        assertNull(first.continuationToken());

        assertEquals(first.bucket(), second.bucket());
        assertEquals(first.prefix(), second.prefix());
        assertEquals("/", second.delimiter(), "Continuation request must keep the '/' delimiter");
        assertEquals(first.maxKeys(), second.maxKeys());
        assertEquals(TOKEN, second.continuationToken());
        assertEquals(first.toBuilder().continuationToken(TOKEN).build(), second,
                     "Continuation request must only differ from the first by the continuation token");

        assertEquals(Arrays.asList("dir/sub1", "dir/a.txt", "dir/sub2", "dir/b.txt"), keys);
    }

    @Test
    void immediateChildrenAreReturnedOnceAcrossPages()
    {
        // Defensive: even if S3 repeats a common prefix / child on a subsequent page,
        // each immediate child must only be emitted once, keeping first-seen order.
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(invocation -> {
            ListObjectsV2Request request = invocation.getArgument(0);
            if (request.continuationToken() == null)
            {
                return page(PREFIX, true, TOKEN,
                            Arrays.asList("dir/sub1/"),
                            Arrays.asList("dir/a.txt"));
            }

            return page(PREFIX, false, null,
                        Arrays.asList("dir/sub1/", "dir/sub2/"),
                        Arrays.asList("dir/a.txt", "dir/b.txt"));
        });

        S3Iterator iterator = new S3Iterator(fileStore, PREFIX, false);
        List<String> keys = drain(iterator);

        assertEquals(Arrays.asList("dir/sub1", "dir/a.txt", "dir/sub2", "dir/b.txt"), keys);
    }

    @Test
    void pagesWithoutNewChildrenAreSkipped()
    {
        // Page 2 only repeats page 1 (or is empty), so it yields no new items; the iterator must keep
        // fetching until page 3 instead of throwing NoSuchElementException or ending early.
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(invocation -> {
            ListObjectsV2Request request = invocation.getArgument(0);
            if (request.continuationToken() == null)
            {
                return page(PREFIX, true, TOKEN,
                            Arrays.asList("dir/sub1/"),
                            Arrays.asList("dir/a.txt"));
            }

            if (TOKEN.equals(request.continuationToken()))
            {
                return page(PREFIX, true, "token-page-3",
                            Arrays.asList("dir/sub1/"),
                            Arrays.asList("dir/a.txt"));
            }

            return page(PREFIX, false, null,
                        Arrays.asList(),
                        Arrays.asList("dir/b.txt"));
        });

        S3Iterator iterator = new S3Iterator(fileStore, PREFIX, false);
        List<String> keys = drain(iterator);

        assertEquals(Arrays.asList("dir/sub1", "dir/a.txt", "dir/b.txt"), keys);
        assertEquals(3, captureListRequests().size());
    }

    @Test
    void incrementalContinuationRequestKeepsOriginalRequest()
    {
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(invocation -> {
            ListObjectsV2Request request = invocation.getArgument(0);
            if (request.continuationToken() == null)
            {
                return page(PREFIX, true, TOKEN,
                            Arrays.asList(),
                            Arrays.asList("dir/a.txt", "dir/sub1/x"));
            }

            return page(PREFIX, false, null,
                        Arrays.asList(),
                        Arrays.asList("dir/sub1/y", "dir/z.txt"));
        });

        S3Iterator iterator = new S3Iterator(fileStore, PREFIX, true);
        List<String> keys = drain(iterator);

        List<ListObjectsV2Request> requests = captureListRequests();
        assertEquals(2, requests.size(), "Expected exactly two list requests, got: " + requests);

        ListObjectsV2Request first = requests.get(0);
        ListObjectsV2Request second = requests.get(1);

        assertEquals(BUCKET, first.bucket());
        assertEquals(PREFIX, first.prefix());
        assertNull(first.delimiter());

        assertEquals(PREFIX, second.prefix());
        assertNull(second.delimiter());
        assertEquals(TOKEN, second.continuationToken());
        assertEquals(first.toBuilder().continuationToken(TOKEN).build(), second,
                     "Continuation request must only differ from the first by the continuation token");

        assertEquals(Arrays.asList("dir/a.txt", "dir/sub1", "dir/sub1/x", "dir/sub1/y", "dir/z.txt"), keys);
    }

    private List<ListObjectsV2Request> captureListRequests()
    {
        ArgumentCaptor<ListObjectsV2Request> captor = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, atLeastOnce()).listObjectsV2(captor.capture());
        return captor.getAllValues();
    }

    private static List<String> drain(S3Iterator iterator)
    {
        List<String> keys = new ArrayList<>();
        int guard = 0;
        while (iterator.hasNext())
        {
            Path path = iterator.next();
            keys.add(((S3Path) path).getKey());
            assertFalse(++guard > 100, "Iterator did not terminate");
        }
        return keys;
    }

    private static ListObjectsV2Response page(String prefix,
                                              boolean truncated,
                                              String nextToken,
                                              List<String> commonPrefixes,
                                              List<String> objectKeys)
    {
        return ListObjectsV2Response.builder()
                                    .prefix(prefix)
                                    .isTruncated(truncated)
                                    .nextContinuationToken(nextToken)
                                    .commonPrefixes(commonPrefixes.stream()
                                                                  .map(p -> CommonPrefix.builder().prefix(p).build())
                                                                  .collect(Collectors.toList()))
                                    .contents(objectKeys.stream()
                                                        .map(k -> S3Object.builder().key(k).size(1L).build())
                                                        .collect(Collectors.toList()))
                                    .build();
    }

}
