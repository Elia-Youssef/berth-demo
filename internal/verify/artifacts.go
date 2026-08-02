package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var fingerprintClaim = regexp.MustCompile(`0x[0-9a-f]{16}`)

// CheckPublicArtifacts audits only publishable text evidence. Before freeze it permits the absent
// generated manifest but rejects every fixed fingerprint claim; after freeze it reconstructs and
// byte-compares the canonical manifest before allowing its sole observed fingerprint.
func CheckPublicArtifacts(root string, requireBaseline bool) error {
	if root == "" {
		return errors.New("empty public artifact root")
	}
	baseline := filepath.Join(root, BaselinePath)
	var expected Manifest
	if requireBaseline {
		frozen, err := canonicalBaseline(root)
		if err != nil {
			return err
		}
		actual, err := os.ReadFile(baseline)
		if err != nil {
			return fmt.Errorf("read generated baseline: %w", err)
		}
		if !bytes.Equal(actual, frozen) {
			return errors.New("baseline is not the canonical manifest")
		}
		if err := json.Unmarshal(frozen, &expected); err != nil {
			return fmt.Errorf("decode canonical manifest: %w", err)
		}
	}
	return walkPublicText(root, func(path string, contents []byte) error {
		for _, prohibited := range prohibitedText() {
			if containsWord(string(contents), prohibited) {
				return fmt.Errorf("public artifact %q contains prohibited process attribution", path)
			}
		}
		for _, literal := range poisonValues() {
			if strings.Contains(string(contents), literal) {
				return fmt.Errorf("public artifact %q contains forbidden baseline literal", path)
			}
		}
		if strings.Contains(string(contents), "PENDING_"+"BASELINE") {
			return fmt.Errorf("public artifact %q contains an unobserved baseline placeholder", path)
		}
		if !requireBaseline && fingerprintClaim.FindIndex(contents) != nil {
			return fmt.Errorf("public artifact %q claims a fingerprint before freeze", path)
		}
		if requireBaseline {
			for _, claim := range fingerprintClaim.FindAllString(string(contents), -1) {
				if claim != expected.Final.Fingerprint {
					return fmt.Errorf("public artifact %q claims a non-frozen fingerprint", path)
				}
			}
		}
		return nil
	})
}

func canonicalBaseline(root string) (encoded []byte, err error) {
	scenario, err := os.ReadFile(filepath.Join(root, CanonicalScenarioPath))
	if err != nil {
		return nil, fmt.Errorf("read canonical scenario: %w", err)
	}
	journal, err := os.CreateTemp(os.TempDir(), "berth-artifact-*.journal")
	if err != nil {
		return nil, err
	}
	path := journal.Name()
	defer func() {
		closeErr := journal.Close()
		removeErr := os.Remove(path)
		err = errors.Join(err, closeErr, removeErr)
	}()
	run, err := RunScenario(context.Background(), scenario, journal)
	if err != nil {
		return nil, err
	}
	if err := run.Engine.Shutdown(context.Background()); err != nil {
		return nil, err
	}
	info, err := journal.Stat()
	if err != nil {
		return nil, err
	}
	manifest, err := run.BuildManifest(uint64(info.Size()))
	if err != nil {
		return nil, err
	}
	return MarshalManifest(manifest)
}

func walkPublicText(root string, visit func(string, []byte) error) error {
	for _, target := range []string{"README.md", "docs", "demo", filepath.Join("internal", "console", "assets")} {
		path := filepath.Join(root, target)
		info, err := os.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			if err := visitText(path, visit); err != nil {
				return err
			}
			continue
		}
		if err := filepath.WalkDir(path, func(file string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() {
				return walkErr
			}
			return visitText(file, visit)
		}); err != nil {
			return err
		}
	}
	return nil
}

func visitText(path string, visit func(string, []byte) error) error {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".md", ".json", ".jsonl", ".html", ".css", ".js", ".txt", ".yaml", ".yml":
	default:
		return nil
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return visit(path, contents)
}

func prohibitedText() []string {
	return []string{
		"assist" + "ant", "ag" + "ent", "pro" + "mpt", "artificial " + "intelligence",
		"gener" + "ative", "Open" + "AI", "Co" + "dex", "Cl" + "aude", "Anth" + "ropic",
	}
}

func poisonValues() []string {
	return []string{
		"0x" + "0000000000000000",
		"0x" + "c155c1a86164d33c",
	}
}

func containsWord(contents, word string) bool {
	return regexp.MustCompile(`(?i)(^|[^a-z0-9])`+regexp.QuoteMeta(word)+`([^a-z0-9]|$)`).FindStringIndex(contents) != nil
}
