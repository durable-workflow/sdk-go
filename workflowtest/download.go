package workflowtest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
)

const cliVersion = "2.39.0"
const cliReleaseURL = "https://github.com/durable-workflow/cli/releases/download/" + cliVersion + "/"

type cliAsset struct {
	name string
	size int64
	sha  string
}

// Digests are pinned from the versioned CLI release's SHA256SUMS.
var cliAssets = map[string]cliAsset{
	"linux/amd64":   {"dw-linux-x86_64", 59379872, "c35b45242f1f706ea61dde86306eff1697219b26e5980345257da5d1a266e798"},
	"linux/arm64":   {"dw-linux-aarch64", 46756032, "23b4c57c0dd5db3193fae7f88a423b1b5545ae0aebca22cd6dd766636845694e"},
	"darwin/amd64":  {"dw-macos-x86_64", 55590480, "ee6e422069d3b59394263fdf631ecb20a34068077406548be3b7a0456f1420d8"},
	"darwin/arm64":  {"dw-macos-aarch64", 47115936, "8febb189d0da009e6dd18efd7bd77e14d1d006e635c5ea01e3775e73242cf2eb"},
	"windows/amd64": {"dw-windows-x86_64.exe", 80336384, "f6f8313493344fe6bd1ba34f61c41a6966193459f51eabf1eee3ded5f86af5a0"},
}

func cachedCLI(ctx context.Context) (string, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	asset, ok := cliAssets[platform]
	if !ok {
		return "", fmt.Errorf("dw %s has no published executable for %s", cliVersion, platform)
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("find dw executable cache: %w", err)
	}
	folder := filepath.Join(cache, "durable-workflow", "sdk-go", "cli", cliVersion)
	return installAsset(ctx, folder, cliReleaseURL, asset)
}

func installAsset(ctx context.Context, folder, releaseURL string, asset cliAsset) (string, error) {
	path := filepath.Join(folder, asset.name)
	if err := verifyAsset(path, asset); err == nil {
		return path, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("verify cached dw executable %q: %w", path, err)
	}

	if err := os.MkdirAll(folder, 0700); err != nil {
		return "", fmt.Errorf("create dw executable cache: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, releaseURL+asset.name, nil)
	if err != nil {
		return "", err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", fmt.Errorf("download dw %s: %w", cliVersion, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download dw %s: HTTP %d", cliVersion, response.StatusCode)
	}

	temp, err := os.CreateTemp(folder, ".dw-download-*")
	if err != nil {
		return "", fmt.Errorf("stage dw executable: %w", err)
	}
	defer os.Remove(temp.Name())
	verified := copyVerifiedAsset(temp, response.Body, asset)
	closed := temp.Close()
	if err := errors.Join(verified, closed); err != nil {
		return "", err
	}
	if err := os.Chmod(temp.Name(), 0700); err != nil {
		return "", fmt.Errorf("make dw executable: %w", err)
	}
	if err := os.Rename(temp.Name(), path); err != nil && verifyAsset(path, asset) != nil {
		return "", fmt.Errorf("cache verified dw executable: %w", err)
	}
	return path, nil
}

func verifyAsset(path string, asset cliAsset) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != asset.size {
		return fmt.Errorf("%s has an invalid file type or size", asset.name)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return copyVerifiedAsset(io.Discard, file, asset)
}

func copyVerifiedAsset(dst io.Writer, source io.Reader, asset cliAsset) error {
	digest := sha256.New()
	size, err := io.Copy(io.MultiWriter(dst, digest), io.LimitReader(source, asset.size+1))
	if err != nil {
		return fmt.Errorf("read dw executable: %w", err)
	}
	if size != asset.size || hex.EncodeToString(digest.Sum(nil)) != asset.sha {
		return fmt.Errorf("%s does not match the pinned length and SHA-256", asset.name)
	}
	return nil
}
