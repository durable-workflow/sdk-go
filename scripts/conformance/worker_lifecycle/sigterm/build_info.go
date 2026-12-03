package main

import (
	"encoding/json"
	"errors"
	"io"
	"runtime/debug"
)

func writeSDKBuildInfo(out io.Writer) error {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return errors.New("the scenario binary has no Go build info")
	}
	return writeSDKModule(out, info)
}

func writeSDKModule(out io.Writer, info *debug.BuildInfo) error {
	const sdkModule = "go.durable-workflow.com/sdk"
	if info.Main.Path == sdkModule {
		return errors.New("the scenario must be built with the SDK as a dependency to report module provenance")
	}
	for _, module := range info.Deps {
		if module.Path != sdkModule {
			continue
		}
		identity := struct {
			Path    string    `json:"path"`
			Version string    `json:"version"`
			Sum     string    `json:"sum"`
			Replace *struct{} `json:"replace,omitempty"`
		}{Path: module.Path, Version: module.Version, Sum: module.Sum}
		if module.Replace != nil {
			// The verifier needs to know a replacement exists. Its path may
			// identify the host and must stay out of the receipt.
			identity.Replace = &struct{}{}
		}
		return json.NewEncoder(out).Encode(identity)
	}
	return errors.New("the scenario binary has no Go SDK dependency in its build info")
}
