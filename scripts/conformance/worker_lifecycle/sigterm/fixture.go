package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
)

// worker-lifecycle-v1.json at durable-workflow/.github@fe82fd46f1c8b10652d28a1e067d2f2a67995631.
const lifecycleFixtureSHA = "349d5e891c1735e37450e1e6c9ab955952737e520841443259d81a3d8465f8d8"

type lifecycleFixture struct {
	SIGTERM struct {
		ExitLimitMS int64 `json:"exit_limit_ms"`
	} `json:"sigterm_drain"`
	Terminal struct {
		ShutdownCase string      `json:"shutdown_case"`
		RetryPolicy  retryPolicy `json:"retry_policy"`
	} `json:"terminal_report"`
}

func loadFixture(path string) (lifecycleFixture, error) {
	var fixture lifecycleFixture
	if path == "" {
		return fixture, errors.New("set DW_LIFECYCLE_FIXTURE to the pinned worker-lifecycle-v1.json")
	}
	err := readPinnedFixture(path, lifecycleFixtureSHA, &fixture)
	return fixture, err
}

func readPinnedFixture(path, expectedSHA string, target any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 64<<10))
	if err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != expectedSHA {
		return errors.New("fixture SHA-256 does not match the pinned contract")
	}
	return json.Unmarshal(data, target)
}
