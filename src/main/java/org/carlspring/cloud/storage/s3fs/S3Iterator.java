package org.carlspring.cloud.storage.s3fs;

import org.carlspring.cloud.storage.s3fs.cache.S3FileAttributesCache;
import org.carlspring.cloud.storage.s3fs.util.S3Utils;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * S3 iterator over folders at first level.
 * Future versions of this class should be return the elements
 * in a incremental way when the #next() method is called.
 */
public class S3Iterator
        implements Iterator<Path>
{

    private static final Logger LOGGER = LoggerFactory.getLogger(S3Iterator.class);

    public static final String ROOT_PATH = "/";

    private final S3FileSystem fileSystem;

    private final S3FileAttributesCache fileAttributesCache;

    private final S3FileStore fileStore;

    private final String key;

    private final List<S3Path> items = Lists.newArrayList();

    private final Set<S3Path> addedVirtualDirectories = Sets.newHashSet();

    /**
     * Paths already returned (or queued to be returned) in non-incremental mode, across all pages,
     * so that each immediate child is emitted exactly once.
     */
    private final Set<S3Path> emittedPaths = Sets.newHashSet();

    /**
     * The request used for the first page. Continuation requests are derived from it, so that the
     * prefix, delimiter and maxKeys stay identical on every page.
     */
    private final ListObjectsV2Request originalRequest;

    private ListObjectsV2Response current;

    private int cursor; // index of next element to return

    private int size;

    private final boolean incremental;

    private final S3Utils s3Utils = new S3Utils();

    private int totalProcessed = 0;

    public S3Iterator(S3Path path)
    {
        this(path, false);
    }

    public S3Iterator(S3Path path, boolean incremental)
    {
        this(path.getFileStore(),
             path.getKey() + (!incremental && !path.getKey().isEmpty() && !path.getKey().endsWith("/") ? "/" : ""),
             incremental);
    }

    public S3Iterator(S3FileStore fileStore, String key, boolean incremental)
    {
        this.originalRequest = buildRequest(fileStore.name(), key, incremental);
        this.fileStore = fileStore;
        this.fileSystem = fileStore.getFileSystem();
        this.fileAttributesCache = fileSystem.getFileAttributesCache();
        this.key = key;
        this.current = fileSystem.getClient().listObjectsV2(originalRequest);
        this.incremental = incremental;

        loadObjects();
    }

    @Override
    public boolean hasNext()
    {
        fetchNextPagesIfNeeded();

        return cursor != size;
    }

    @Override
    public S3Path next()
    {
        fetchNextPagesIfNeeded();

        if (cursor == size)
        {
            throw new NoSuchElementException();
        }

        ++totalProcessed;

        return items.get(cursor++);
    }

    @Override
    public void remove()
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Fetches continuation pages until there is at least one item to return or the listing is exhausted.
     * A page can yield no new items (e.g. when all of its entries were already returned by earlier pages),
     * so a single fetch is not enough.
     */
    private void fetchNextPagesIfNeeded()
    {
        while (cursor == size && current.isTruncated())
        {
            ListObjectsV2Request request = originalRequest.toBuilder()
                                                          .continuationToken(current.nextContinuationToken())
                                                          .build();

            this.current = fileSystem.getClient().listObjectsV2(request);

            loadObjects();
        }
    }

    public int getTotalProcessed()
    {
        return totalProcessed;
    }

    private void loadObjects()
    {
        this.items.clear();

        if (incremental)
        {
            parseObjects();
        }
        else
        {
            parseObjectListing(key, items, current);
        }

        this.size = items.size();
        this.cursor = 0;
    }

    private void parseObjects()
    {
        for (final S3Object object : current.contents())
        {
            final String objectKey = object.key();

            String[] keyParts = S3Utils.key2Parts(objectKey);

            addParentPaths(keyParts);

            S3Path path = new S3Path(fileSystem, ROOT_PATH + fileStore.name(), keyParts);

            if (!items.contains(path))
            {
                items.add(path);
            }
        }
    }

    private void addParentPaths(String[] keyParts)
    {
        if (keyParts.length <= 1)
        {
            return;
        }

        String[] subParts = Arrays.copyOf(keyParts, keyParts.length - 1);

        List<S3Path> parentPaths = new ArrayList<>();

        while (subParts.length > 0)
        {
            S3Path path = new S3Path(fileSystem, ROOT_PATH + fileStore.name(), subParts);
            String prefix = current.prefix();

            String parentKey = path.getKey();
            if (prefix.length() > parentKey.length() && prefix.contains(parentKey))
            {
                break;
            }

            if (items.contains(path) || addedVirtualDirectories.contains(path))
            {
                subParts = Arrays.copyOf(subParts, subParts.length - 1);
                continue;
            }

            parentPaths.add(path);

            addedVirtualDirectories.add(path);

            subParts = Arrays.copyOf(subParts, subParts.length - 1);
        }

        Collections.reverse(parentPaths);

        items.addAll(parentPaths);
    }

    /**
     * add to the listPath the elements at the same level that s3Path
     *
     * @param key      the uri to parse
     * @param listPath List not null list to add
     * @param current  List<S3Object> to walk
     */
    private void parseObjectListing(String key, List<S3Path> listPath, ListObjectsV2Response current)
    {
        for (CommonPrefix commonPrefix : current.commonPrefixes())
        {
            if (!commonPrefix.prefix().equals("/"))
            {
                S3Path s3Path = new S3Path(fileSystem, "/" + fileStore.name(), S3Utils.key2Parts(commonPrefix.prefix()));
                if (!emittedPaths.add(s3Path))
                {
                    continue;
                }

                listPath.add(s3Path);
                try {
                    fileAttributesCache.put(s3Path, s3Utils.getS3FileAttributes(s3Path));
                } catch (NoSuchFileException e) { //NOPMD
                    //NOPMD
                } catch (IOException e) {
                    // The listing itself succeeded - this is only a best-effort cache preload. Don't fail the
                    // iteration (e.g. for credentials with s3:ListBucket, but without s3:GetObject) and don't cache
                    // anything, so that reading the attributes later on reports the actual failure.
                    LOGGER.debug("Could not preload the attributes of {}", s3Path, e);
                }
            }
        }

        // TODO: figure our a way to efficiently preprocess commonPrefix basicFileAttributes
        for (final S3Object object : current.contents())
        {
            final String objectKey = object.key();

            // we only want the first level
            String immediateDescendantKey = getImmediateDescendant(key, objectKey);
            if (immediateDescendantKey != null)
            {
                S3Path descendentPart = new S3Path(fileSystem,
                                                   "/" + fileStore.name(),
                                                   S3Utils.key2Parts(immediateDescendantKey));

                if (emittedPaths.add(descendentPart))
                {
                    listPath.add(descendentPart);
                    fileAttributesCache.put(descendentPart, s3Utils.toS3FileAttributes(object, descendentPart.getKey()));
                }
            }
        }
    }

    /**
     * The current #buildRequest() get all subdirectories and her content.
     * This method filter the keyChild and check if is a inmediate
     * descendant of the keyParent parameter
     *
     * @param keyParent String
     * @param keyChild  String
     * @return String parsed
     * or null when the keyChild and keyParent are the same and not have to be returned
     */
    private String getImmediateDescendant(String keyParent, String keyChild)
    {
        keyParent = deleteExtraPath(keyParent);
        keyChild = deleteExtraPath(keyChild);

        final int parentLen = keyParent.length();
        final String childWithoutParent = deleteExtraPath(keyChild.substring(parentLen));

        String[] parts = childWithoutParent.split("/");
        if (parts.length > 0 && !parts[0].isEmpty())
        {
            return keyParent + "/" + parts[0];
        }

        return null;
    }

    private String deleteExtraPath(String keyChild)
    {
        if (keyChild.startsWith("/"))
        {
            keyChild = keyChild.substring(1);
        }

        if (keyChild.endsWith("/"))
        {
            keyChild = keyChild.substring(0, keyChild.length() - 1);
        }

        return keyChild;
    }

    ListObjectsV2Request buildRequest(String bucketName, String key, boolean incremental)
    {
        return buildRequest(bucketName, key, incremental, null);
    }

    ListObjectsV2Request buildRequest(String bucketName, String key, boolean incremental, Integer maxKeys)
    {
        ListObjectsV2Request.Builder builder = ListObjectsV2Request.builder();
        builder.bucket(bucketName)
               .prefix(key)
               .maxKeys(maxKeys);

        if (!incremental)
        {
            builder.delimiter("/");
        }
        return builder.build();
    }

}
