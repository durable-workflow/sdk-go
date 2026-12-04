package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strings"
)

var settings = []struct{ key, value, fallback string }{
	{"DURABLE_WORKFLOW_RUNTIME_URL", "http://localhost:8080", "DURABLE_WORKFLOW_SERVER_URL"},
	{"DURABLE_WORKFLOW_NAMESPACE", "default", "DURABLE_WORKFLOW_RUNTIME_NAMESPACE"},
	{"DURABLE_WORKFLOW_TASK_QUEUE", "default", ""},
	{"DURABLE_WORKFLOW_TOKEN", "", ""},
	{"DURABLE_WORKFLOW_CLIENT_TOKEN", "", ""},
	{"DURABLE_WORKFLOW_WORKER_TOKEN", "", ""},
	{"DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS", "5", ""},
	{"DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS", "60", ""},
	{"DURABLE_WORKFLOW_WORKER_ID", "", ""},
}

func configureEnvironment(source []byte, example bool) []byte {
	present := make(map[string]bool)
	configured := make(map[string]bool)
	for _, line := range strings.Split(string(source), "\n") {
		line = strings.TrimSpace(line)
		comment := strings.HasPrefix(line, "#")
		line = strings.TrimSpace(strings.TrimPrefix(line, "#"))
		if key, _, ok := strings.Cut(strings.TrimPrefix(line, "export "), "="); ok {
			key = strings.TrimSpace(key)
			present[key] = true
			if !comment {
				configured[key] = true
			}
		}
	}
	newline := "\n"
	if bytes.Contains(source, []byte("\r\n")) {
		newline = "\r\n"
	}
	var additions strings.Builder
	for _, setting := range settings {
		if present[setting.key] {
			continue
		}
		_, environment := os.LookupEnv(setting.key)
		_, fallback := os.LookupEnv(setting.fallback)
		if example || environment || fallback || configured[setting.fallback] {
			additions.WriteString("# ")
		}
		additions.WriteString(setting.key + "=" + setting.value + newline)
	}
	if additions.Len() == 0 {
		return source
	}
	separator := ""
	if len(source) != 0 {
		separator = newline
		if !bytes.HasSuffix(source, []byte{'\n'}) {
			separator += newline
		}
	}
	return insertText(source, len(source), separator+"# Durable Workflow"+newline+additions.String())
}

const stockDev = `concurrently --kill-others --names server,queue,vite --prefix-colors blue,green,magenta "npm run dev:server" "npm run dev:queue" "npm run dev:vite"`
const workerScript = `"npm run dev:workflow"`

var stockQueue = regexp.MustCompile(`^(go run github\.com/air-verse/air@v[0-9]+\.[0-9]+\.[0-9]+) -tmp_dir storage/framework/air-queue -build\.args_bin queue:work$`)

func wireDevelopment(source []byte) (updated []byte, manual bool, err error) {
	if len(source) == 0 {
		return source, true, nil
	}
	if !json.Valid(source) {
		return nil, false, errors.New("invalid JSON")
	}
	manifest := jsonProperties(source)
	scripts, ok := manifest["scripts"]
	if !ok {
		return source, true, nil
	}
	object := source[scripts.start:scripts.end]
	properties := jsonProperties(object)
	dev, ok := properties["dev"]
	if !ok {
		return source, true, nil
	}
	var command string
	if err := json.Unmarshal(object[dev.start:dev.end], &command); err != nil {
		return source, true, nil
	}
	included := strings.Contains(command, workerScript)
	if !included && command != stockDev {
		return source, true, nil
	}
	_, existingWorker := properties["dev:workflow"]
	if included && existingWorker {
		return source, false, nil
	}
	var worker string
	if !existingWorker {
		queue, ok := properties["dev:queue"]
		var queueCommand string
		if !ok || json.Unmarshal(object[queue.start:queue.end], &queueCommand) != nil {
			return source, true, nil
		}
		template := stockQueue.FindStringSubmatch(queueCommand)
		if template == nil {
			return source, true, nil
		}
		worker = template[1] + " -tmp_dir storage/framework/air-workflow -build.args_bin durable-workflow:work"
	}
	updated = source
	if !included {
		command = strings.Replace(command, "--names server,queue,vite ", "--names server,queue,vite,workflow ", 1)
		command = strings.Replace(command, "--prefix-colors blue,green,magenta ", "--prefix-colors blue,green,magenta,yellow ", 1)
		encoded, _ := json.Marshal(command + " " + workerScript)
		valueStart := scripts.start + dev.start
		updated = append(insertText(source[:valueStart], valueStart, string(encoded)), source[scripts.start+dev.end:]...)
	}
	if !existingWorker {
		key := scripts.start + dev.key
		line := bytes.LastIndexByte(source[:key], '\n') + 1
		indent := source[line:key]
		separator := " "
		if line > 0 && len(bytes.TrimSpace(indent)) == 0 {
			separator = "\n" + string(indent)
			if line > 1 && source[line-2] == '\r' {
				separator = "\r" + separator
			}
		}
		encoded, _ := json.Marshal(worker)
		updated = insertText(updated, key, `"dev:workflow": `+string(encoded)+","+separator)
	}
	return updated, false, nil
}

type jsonSpan struct{ key, start, end int }

// jsonProperties locates the entries of one object without reformatting it.
func jsonProperties(object []byte) map[string]jsonSpan {
	decoder := json.NewDecoder(bytes.NewReader(object))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil
	}
	properties := make(map[string]jsonSpan)
	for decoder.More() {
		key := int(decoder.InputOffset())
		for object[key] != '"' {
			key++
		}
		name, err := decoder.Token()
		if err != nil {
			return nil
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil
		}
		keyName := name.(string)
		if _, duplicate := properties[keyName]; duplicate {
			return nil
		}
		end := int(decoder.InputOffset())
		properties[keyName] = jsonSpan{key, end - len(value), end}
	}
	return properties
}
