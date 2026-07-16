package backends

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
)

// AzureConfig holds Azure-specific configuration for the Azure Blob Storage backend.
// These are resolved from environment variables in main.go using the
// GOBUILDCACHE_-prefixed convention (see resolveAzureConfig), allowing users to
// provide Azure credentials without polluting the environment for other processes
// (e.g., test binaries spawned by go test).
type AzureConfig struct {
	// Account is the storage account name, used to build the service endpoint
	// (https://<account>.blob.core.windows.net) when no connection string is set.
	Account string
	// ConnectionString, if set, takes precedence over DefaultAzureCredential.
	ConnectionString string
}

// Azure implements Backend using Azure Blob Storage.
// This backend only handles Azure operations; local disk caching is handled by server.go.
type Azure struct {
	client    *azblob.Client
	container string
	prefix    string
	ctx       context.Context
}

// NewAzure creates a new Azure Blob Storage-based cache backend.
// containerName is the Azure container (equivalent to an S3/GCS bucket) where cache
// files will be stored. prefix is an optional prefix for all blob names.
//
// Authentication: if cfg.ConnectionString is set it is used directly; otherwise
// cfg.Account is required and DefaultAzureCredential (managed identity, az login,
// env vars, etc.) is used against the account's blob endpoint.
func NewAzure(containerName, prefix string, cfg AzureConfig) (*Azure, error) {
	ctx := context.Background()

	var client *azblob.Client
	var err error
	switch {
	case cfg.ConnectionString != "":
		client, err = azblob.NewClientFromConnectionString(cfg.ConnectionString, nil)
	case cfg.Account != "":
		cred, cerr := azidentity.NewDefaultAzureCredential(nil)
		if cerr != nil {
			return nil, fmt.Errorf("failed to create Azure credential: %w", cerr)
		}
		url := fmt.Sprintf("https://%s.blob.core.windows.net/", cfg.Account)
		client, err = azblob.NewClient(url, cred, nil)
	default:
		return nil, fmt.Errorf("azure backend requires AZURE_STORAGE_CONNECTION_STRING or AZURE_ACCOUNT")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create Azure client: %w", err)
	}

	backend := &Azure{
		client:    client,
		container: containerName,
		prefix:    prefix,
		ctx:       ctx,
	}

	// Test container access by fetching its properties (mirrors the GCS bucket
	// Attrs check).
	if _, err := client.ServiceClient().NewContainerClient(containerName).GetProperties(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to access Azure container %s: %w", containerName, err)
	}

	return backend, nil
}

// Put stores an object in Azure Blob Storage.
func (a *Azure) Put(actionID, outputID []byte, body io.Reader, bodySize int64) error {
	key := a.actionIDToKey(actionID)

	meta := map[string]*string{
		"outputid": to.Ptr(hex.EncodeToString(outputID)),
		"size":     to.Ptr(strconv.FormatInt(bodySize, 10)),
		"time":     to.Ptr(strconv.FormatInt(time.Now().Unix(), 10)),
	}

	// UploadStream handles a nil/empty body fine, uploading an empty blob so a
	// subsequent Get still hits.
	if body == nil {
		body = strings.NewReader("")
	}

	_, err := a.client.UploadStream(a.ctx, a.container, key, body, &azblob.UploadStreamOptions{
		Metadata: meta,
	})
	if err != nil {
		return fmt.Errorf("failed to upload to Azure: %w", err)
	}

	return nil
}

// Get retrieves an object from Azure Blob Storage.
// Returns the object data as an io.ReadCloser that must be closed by the caller.
func (a *Azure) Get(actionID []byte) ([]byte, io.ReadCloser, int64, *time.Time, bool, error) {
	key := a.actionIDToKey(actionID)

	resp, err := a.client.DownloadStream(a.ctx, a.container, key, nil)
	if err != nil {
		if bloberror.HasCode(err, bloberror.BlobNotFound) {
			return nil, nil, 0, nil, true, nil
		}
		return nil, nil, 0, nil, true, fmt.Errorf("failed to download from Azure: %w", err)
	}

	meta := normalizeMetadata(resp.Metadata)

	outputID, err := hex.DecodeString(meta["outputid"])
	if err != nil {
		if resp.Body != nil {
			resp.Body.Close()
		}
		return nil, nil, 0, nil, true, nil
	}

	// Fall back to the blob's content length / last-modified time if the metadata
	// trio is missing.
	size := parseSize(meta["size"], resp.ContentLength)
	putTime := parsePutTime(meta["time"], resp.LastModified)

	return outputID, resp.Body, size, putTime, false, nil
}

// normalizeMetadata lower-cases metadata keys, since Azure canonicalizes them
// (e.g. "Outputid") unlike GCS/S3.
func normalizeMetadata(raw map[string]*string) map[string]string {
	meta := make(map[string]string, len(raw))
	for k, v := range raw {
		if v != nil {
			meta[strings.ToLower(k)] = *v
		}
	}
	return meta
}

func parseSize(sizeStr string, fallback *int64) int64 {
	if size, err := strconv.ParseInt(sizeStr, 10, 64); err == nil {
		return size
	}
	if fallback != nil {
		return *fallback
	}
	return 0
}

func parsePutTime(timeStr string, fallback *time.Time) *time.Time {
	if timeStr != "" {
		if putTimeUnix, err := strconv.ParseInt(timeStr, 10, 64); err == nil {
			t := time.Unix(putTimeUnix, 0)
			return &t
		}
	}
	return fallback
}

// Close performs cleanup operations. The azblob client needs no explicit close.
func (a *Azure) Close() error {
	return nil
}

// Clear removes all entries from the cache in Azure Blob Storage.
func (a *Azure) Clear() error {
	pager := a.client.NewListBlobsFlatPager(a.container, &azblob.ListBlobsFlatOptions{
		Prefix: &a.prefix,
	})

	for pager.More() {
		page, err := pager.NextPage(a.ctx)
		if err != nil {
			return fmt.Errorf("failed to list Azure blobs: %w", err)
		}
		for _, blob := range page.Segment.BlobItems {
			if blob.Name == nil {
				continue
			}
			// Continue deleting other blobs even if one fails.
			_, _ = a.client.DeleteBlob(a.ctx, a.container, *blob.Name, nil)
		}
	}

	return nil
}

// actionIDToKey converts an actionID to an Azure blob name.
func (a *Azure) actionIDToKey(actionID []byte) string {
	hexID := hex.EncodeToString(actionID)
	if a.prefix != "" {
		return a.prefix + hexID
	}
	return hexID
}

var _ Backend = (*Azure)(nil)
