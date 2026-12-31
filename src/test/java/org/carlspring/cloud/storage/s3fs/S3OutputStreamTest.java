package org.carlspring.cloud.storage.s3fs;

import org.assertj.core.api.Assertions;
import org.carlspring.cloud.storage.s3fs.cache.S3FileAttributesCache;
import org.carlspring.cloud.storage.s3fs.util.S3ClientMock;
import org.carlspring.cloud.storage.s3fs.util.S3MockFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.Header;
import software.amazon.awssdk.services.s3.model.*;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.carlspring.cloud.storage.s3fs.S3OutputStream.MAX_ALLOWED_UPLOAD_PARTS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class S3OutputStreamTest extends BaseTest
{

    private static final String BUCKET_NAME = "s3OutputStreamTest";

    @Captor
    private ArgumentCaptor<PutObjectRequest> putObjectCaptor;

    @Captor
    private ArgumentCaptor<RequestBody> requestBodyCaptor;

    @BeforeEach
    void resetClient()
    {
        // The mock client is a shared singleton spy; drop stubs and invocations left behind by other tests.
        reset(S3MockFactory.getS3ClientMock());
    }

    private static Stream<Arguments> offsetAndLengthForWriteProvider()
    {
        return Stream.of(
                Arguments.of(-1, 0),
                Arguments.of(5, 0),
                Arguments.of(0, -1),
                Arguments.of(0, 1),
                Arguments.of(-1, -1)
        );
    }

    @Test
    void openAndCloseProducesEmptyObject()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);
        final byte[] data = new byte[0];

        //when
        underTest.close();

        //then
        assertThatBytesHaveBeenPut(client, data);
    }

    @Test
    void writeToClosedStreamShouldProduceExceptionThreadSafe()
            throws ExecutionException, InterruptedException, IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);
        final S3ObjectId objectId = S3ObjectId.builder().bucket(BUCKET_NAME).key(key).build();

        final S3OutputStream outputStream = new S3OutputStream(client, objectId);

        // Simulate closing the outputStream from another thread.
        Runnable closeStreamRunnable = () -> {
            try
            {
                outputStream.close();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        };
        closeStreamRunnable.run();

        CountDownLatch count = new CountDownLatch(1);
        AtomicBoolean alreadyClosedException = new AtomicBoolean(false);
        Runnable runnable = () -> {
            count.countDown();
            try
            {
                outputStream.write(new byte[0]);
            }
            catch (S3OutputStream.StreamAlreadyClosedException e)
            {
                alreadyClosedException.set(true);
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        };

        CompletableFuture[] futures = new CompletableFuture[] {
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
        };
        count.countDown();

        CompletableFuture.allOf(futures).get();
        assertTrue(alreadyClosedException.get());
    }

    @Test
    void closingStreamShouldBeThreadSafe()
            throws ExecutionException, InterruptedException, IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);
        final S3ObjectId objectId = S3ObjectId.builder().bucket(BUCKET_NAME).key(key).build();

        final S3OutputStream outputStream = new S3OutputStream(client, objectId);

        // Simulate closing the outputStream from another thread.
        Runnable closeStreamRunnable = () -> {
            try
            {
                outputStream.close();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        };
        closeStreamRunnable.run();

        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger counter = new AtomicInteger();
        Runnable runnable = () -> {
            latch.countDown();
            if(outputStream.isClosed()) {
                counter.incrementAndGet();
            }
        };

        CompletableFuture[] futures = new CompletableFuture[] {
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
                CompletableFuture.runAsync(runnable),
        };
        latch.countDown();

        CompletableFuture.allOf(futures).get();
        assertThat(counter).hasValue(5);
    }

    @Test
    void zeroBytesWrittenProduceEmptyObject()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);
        final byte[] data = new byte[0];

        //when
        underTest.write(data);
        underTest.close();

        //then
        assertThatBytesHaveBeenPut(client, data);
    }

    @ParameterizedTest(name = "{index} ==> offset={0}, length={1}")
    @MethodSource("offsetAndLengthForWriteProvider")
    void invalidValuesForOffsetAndLengthProducesIndexOutOfBoundsException(final int offset,
                                                                          final int length)
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);
        final byte[] data = new byte[0];

        //when
        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IndexOutOfBoundsException.class,
                                                 () -> underTest.write(data, offset, length));

        //then
        assertNotNull(exception);
    }

    @Test
    void closeAndWriteProducesIOException()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int threeMiB = 3 * 1024 * 1024;

        final byte[] data = newRandomData(sixMiB);

        //when
        underTest.write(data, 0, sixMiB);
        underTest.close();

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, threeMiB, threeMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void maxNumberOfUploadPartsReachedProducesIOException()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int twelveMiB = 12 * 1024 * 1024;

        final byte[] data = newRandomData(twelveMiB);

        //when
        underTest.write(data, 0, sixMiB);
        underTest.setPartETags(getPartEtagsMaxList());

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, sixMiB, sixMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void smallDataUsesPutObject()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);
        final byte[] data = newRandomData(64);

        //when
        underTest.write(data);
        underTest.close();

        //then
        assertThatBytesHaveBeenPut(client, data);
    }

    @Test
    void bigDataUsesMultipartUpload()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int threeMiB = 3 * 1024 * 1024;

        final byte[] data = newRandomData(sixMiB);

        //when
        underTest.write(data, 0, threeMiB);
        underTest.write(data, threeMiB, threeMiB);
        underTest.close();

        //then
        assertThatBytesHaveBeenUploaded(client, data);
    }

    @Test
    void whenCreateMultipartUploadFailsThenAnExceptionIsThrown()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int eightMiB = 8 * 1024 * 1024;
        final int fourMiB = 4 * 1024 * 1024;

        final byte[] data = newRandomData(eightMiB);

        final SdkException sdkException = SdkException.builder().message("error").build();
        final CreateMultipartUploadRequest request = CreateMultipartUploadRequest.builder()
                                                                                 .bucket(BUCKET_NAME)
                                                                                 .key(key)
                                                                                 .metadata(new HashMap<>())
                                                                                 .build();
        doThrow(sdkException).when(client).createMultipartUpload(request);

        //when
        underTest.write(data, 0, fourMiB);

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, fourMiB, fourMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void whenCreateMultipartUploadReturnsNullUploadIdThenAnExceptionIsThrown()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int threeMiB = 3 * 1024 * 1024;

        final byte[] data = newRandomData(sixMiB);

        final CreateMultipartUploadResponse response = mock(CreateMultipartUploadResponse.class);
        when(response.uploadId()).thenReturn(null);

        final CreateMultipartUploadRequest request = CreateMultipartUploadRequest.builder()
                                                                                 .bucket(BUCKET_NAME)
                                                                                 .key(key)
                                                                                 .metadata(new HashMap<>())
                                                                                 .build();
        doReturn(response).when(client).createMultipartUpload(request);

        //when
        underTest.write(data, 0, threeMiB);

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, threeMiB, threeMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void whenUploadPartFailsThenAnExceptionIsThrown()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int threeMiB = 3 * 1024 * 1024;

        final byte[] data = newRandomData(sixMiB);

        final SdkException sdkException = SdkException.builder().message("error").build();
        doThrow(sdkException).when(client).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));

        //when
        underTest.write(data, 0, threeMiB);

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, threeMiB, threeMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void whenUploadPartAndAbortMultipartFailsThenAnExceptionIsThrown()
            throws IOException
    {
        //given
        final String key = getTestBasePath() + "/" + randomUUID();
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        client.bucket(BUCKET_NAME).file(key);

        final S3ObjectId objectId = S3ObjectId.builder()
                                              .bucket(BUCKET_NAME)
                                              .key(key)
                                              .build();

        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final int sixMiB = 6 * 1024 * 1024;
        final int threeMiB = 3 * 1024 * 1024;

        final byte[] data = newRandomData(sixMiB);

        final SdkException sdkException = SdkException.builder().message("error").build();
        doThrow(sdkException).when(client).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        doThrow(sdkException).when(client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

        //when
        underTest.write(data, 0, threeMiB);

        // We're expecting an exception here to be thrown
        final Exception exception = assertThrows(IOException.class,
                                                 () -> underTest.write(data, threeMiB, threeMiB));

        //then
        assertNotNull(exception);
    }

    @Test
    void contentTypeAndCacheControlAreSentAsHeadersForSinglePartUploads()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);

        final S3OutputStream underTest = new S3OutputStream(client, objectId, null, metadataWithContentType(),
                                                            "no-cache");

        //when
        underTest.write(newRandomData(64));
        underTest.close();

        //then
        verify(client).putObject(putObjectCaptor.capture(), any(RequestBody.class));
        final PutObjectRequest request = putObjectCaptor.getValue();
        assertEquals("text/plain", request.contentType());
        assertEquals("no-cache", request.cacheControl());
        assertThat(request.metadata()).containsOnly(entry("custom", "value"));
    }

    @Test
    void contentTypeAndCacheControlAreSentAsHeadersForMultipartUploads()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);

        final S3OutputStream underTest = new S3OutputStream(client, objectId, null, metadataWithContentType(),
                                                            "no-cache");

        //when
        underTest.write(newRandomData(6 * 1024 * 1024));
        underTest.close();

        //then
        final ArgumentCaptor<CreateMultipartUploadRequest> captor =
                ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
        verify(client).createMultipartUpload(captor.capture());
        final CreateMultipartUploadRequest request = captor.getValue();
        assertEquals("text/plain", request.contentType());
        assertEquals("no-cache", request.cacheControl());
        assertThat(request.metadata()).containsOnly(entry("custom", "value"));
    }

    @Test
    void emptyCacheControlIsNotSent()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);

        final S3OutputStream underTest = new S3OutputStream(client, objectId, null, new HashMap<>(), "");

        //when
        underTest.write(newRandomData(64));
        underTest.close();

        //then
        verify(client).putObject(putObjectCaptor.capture(), any(RequestBody.class));
        assertNull(putObjectCaptor.getValue().cacheControl());
    }

    @Test
    void partSizeGrowsSoThatTheMaximumObjectSizeFitsInTheAllowedNumberOfParts()
    {
        final S3OutputStream.PartSizePolicy policy = S3OutputStream.PartSizePolicy.DEFAULT;

        assertEquals(MAX_ALLOWED_UPLOAD_PARTS, policy.getMaxParts());
        assertEquals(5 << 20, policy.partSize(1));
        assertEquals(5 << 20, policy.partSize(500));
        assertEquals(10 << 20, policy.partSize(501));
        assertEquals(1 << 30, policy.partSize(MAX_ALLOWED_UPLOAD_PARTS));

        long capacity = 0;
        for (int partNumber = 1; partNumber <= policy.getMaxParts(); partNumber++)
        {
            final int partSize = policy.partSize(partNumber);
            assertThat(partSize).isBetween(5 << 20, 1 << 30);
            capacity += partSize;
        }

        // Amazon S3 maximum object size: 5 TiB.
        assertThat(capacity).isGreaterThanOrEqualTo(5L << 40);
    }

    @Test
    void writingUpToTheLastAllowedPartCompletesTheUpload()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);

        // Parts 1-2: 4 bytes, parts 3-4: 8 bytes, part 5 (last): 16 bytes => 40 bytes in total.
        final S3OutputStream.PartSizePolicy policy = new S3OutputStream.PartSizePolicy(4, 16, 2, 5);
        final S3OutputStream underTest = newOutputStream(client, objectId, policy);
        final byte[] data = newRandomData(40);

        //when
        for (final byte b : data)
        {
            underTest.write(b);
        }
        underTest.close();

        //then
        final ArgumentCaptor<UploadPartRequest> captor = ArgumentCaptor.forClass(UploadPartRequest.class);
        verify(client, times(5)).uploadPart(captor.capture(), any(RequestBody.class));
        assertThat(captor.getAllValues()).extracting(UploadPartRequest::partNumber).containsExactly(1, 2, 3, 4, 5);
        assertThat(captor.getAllValues()).extracting(UploadPartRequest::contentLength)
                                         .containsExactly(4L, 4L, 8L, 8L, 16L);
        verify(client).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(client, never()).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
        assertArrayEquals(data, client.getUploadedParts());
    }

    @Test
    void writingBeyondTheLastAllowedPartFailsAndAbortsTheUpload()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);

        final S3OutputStream.PartSizePolicy policy = new S3OutputStream.PartSizePolicy(4, 16, 2, 5);
        final S3OutputStream underTest = newOutputStream(client, objectId, policy);
        // Byte by byte, so that every part has the size the policy asks for: 4 + 4 + 8 + 8 + 16 = 40 bytes.
        for (final byte b : newRandomData(40))
        {
            underTest.write(b);
        }

        //when
        final IOException exception = assertThrows(IOException.class, () -> underTest.write(1));

        //then
        assertThat(exception).hasMessageContaining("maximum");
        assertTrue(underTest.isClosed());
        verify(client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
        verify(client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));

        final ArgumentCaptor<UploadPartRequest> captor = ArgumentCaptor.forClass(UploadPartRequest.class);
        verify(client, atLeastOnce()).uploadPart(captor.capture(), any(RequestBody.class));
        assertThat(captor.getAllValues()).extracting(UploadPartRequest::partNumber).allMatch(n -> n <= 5);

        // Closing a failed stream must not try to complete the upload.
        underTest.close();
        verify(client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    }

    @Test
    void closeDoesNotUploadAnEmptyFinalPart()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);
        final S3OutputStream underTest = new S3OutputStream(client, objectId);
        final byte[] data = newRandomData(5 * 1024 * 1024);

        //when
        underTest.write(data);
        underTest.close();

        //then
        verify(client, times(1)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        verify(client).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        assertArrayEquals(data, client.getUploadedParts());
    }

    @Test
    void whenCompleteMultipartUploadFailsThenTheUploadIsAborted()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);
        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        final SdkException sdkException = SdkException.builder().message("error").build();
        doThrow(sdkException).when(client).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));

        underTest.write(newRandomData(6 * 1024 * 1024));

        //when
        final IOException exception = assertThrows(IOException.class, underTest::close);

        //then
        assertSame(sdkException, exception.getCause());
        assertTrue(underTest.isClosed());
        verify(client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

        // A second close is a no-op.
        underTest.close();
        verify(client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    }

    @Test
    void whenUploadingTheFinalPartFailsThenTheUploadIsAborted()
            throws IOException
    {
        //given
        final S3ClientMock client = S3MockFactory.getS3ClientMock();
        final S3ObjectId objectId = newObjectId(client);
        final S3OutputStream underTest = new S3OutputStream(client, objectId);

        underTest.write(newRandomData(6 * 1024 * 1024));
        underTest.write(newRandomData(64));

        final SdkException sdkException = SdkException.builder().message("error").build();
        doThrow(sdkException).when(client).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));

        //when
        assertThrows(IOException.class, underTest::close);

        //then
        assertTrue(underTest.isClosed());
        verify(client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
        verify(client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    }

    private static S3ObjectId newObjectId(final S3ClientMock client)
            throws IOException
    {
        final String key = getTestBasePath() + "/" + randomUUID();
        client.bucket(BUCKET_NAME).file(key);

        return S3ObjectId.builder().bucket(BUCKET_NAME).key(key).build();
    }

    private static S3OutputStream newOutputStream(final S3ClientMock client,
                                                  final S3ObjectId objectId,
                                                  final S3OutputStream.PartSizePolicy policy)
    {
        return new S3OutputStream(client, objectId, null, new HashMap<>(), "",
                                  new S3FileAttributesCache(S3Factory.CACHE_ATTRIBUTES_TTL_DEFAULT,
                                                            S3Factory.CACHE_ATTRIBUTES_SIZE_DEFAULT),
                                  policy);
    }

    private static Map<String, String> metadataWithContentType()
    {
        final Map<String, String> metadata = new HashMap<>();
        metadata.put(Header.CONTENT_TYPE, "text/plain");
        metadata.put("custom", "value");
        return metadata;
    }

    private void assertThatBytesHaveBeenPut(final S3ClientMock client,
                                            final byte[] data)
            throws IOException
    {
        verify(client, atLeastOnce()).putObject(putObjectCaptor.capture(), requestBodyCaptor.capture());

        final PutObjectRequest putObjectRequest = putObjectCaptor.getValue();
        assertEquals(data.length, putObjectRequest.contentLength());
        assertThat(putObjectRequest.metadata()).doesNotContainKey(Header.CONTENT_LENGTH);

        final byte[] putData;
        try (final InputStream inputStream = requestBodyCaptor.getValue().contentStreamProvider().newStream();
             final DataInputStream dataInputStream = new DataInputStream(inputStream))
        {
            putData = new byte[data.length];
            dataInputStream.readFully(putData);
            assertEquals(inputStream.read(), -1);
        }

        assertArrayEquals(data, putData, "Mismatch between expected content and actual content");
    }

    private void assertThatBytesHaveBeenUploaded(final S3ClientMock client,
                                                 final byte[] data)
    {
        final InOrder inOrder = inOrder(client);

        inOrder.verify(client).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        inOrder.verify(client, atLeastOnce()).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        inOrder.verify(client).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        inOrder.verifyNoMoreInteractions();

        assertArrayEquals(data, client.getUploadedParts(), "Mismatch between expected content and actual content");
    }

    private static byte[] newRandomData(final int size)
    {
        final byte[] data = new byte[size];
        new Random().nextBytes(data);
        return data;
    }

    private List<String> getPartEtagsMaxList()
    {
        return Stream.generate(String::new).limit(MAX_ALLOWED_UPLOAD_PARTS).collect(Collectors.toList());
    }

}
