package packartifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/yamlsource"
)

const (
	HiveAddress    = "https://github.com/division-sh/hive"
	hiveRefs       = HiveAddress + ".git/info/refs?service=git-upload-pack"
	hiveRaw        = "https://raw.githubusercontent.com/division-sh/hive/"
	hiveMain       = "refs/heads/main"
	hiveIndexLimit = 2 << 20
)

type HiveFetchError struct {
	cause string
	page  string
}

func (e *HiveFetchError) Cause() string { return e.cause }

func (e *HiveFetchError) Error() string {
	return fmt.Sprintf("Could not reach the Hive: %s. Nothing was changed. Try again, or copy the folder from %s.", e.cause, e.page)
}

// HiveIndexRefusal reports every incompatible manifest from the one package capture.
func (e *PackageCompatibilityError) HiveIndexRefusal(entry string) error {
	var refusals []error
	for _, failure := range append([]PackageCompatibilityError{*e}, e.later...) {
		refusals = append(refusals, fmt.Errorf("%s can't be listed: %s needs Swarm platform %s, and this is %s. Check the entry with this Swarm and change the range, or leave the entry out.",
			entry, failure.member, failure.Range, failure.Platform))
	}
	return errors.Join(refusals...)
}

type HiveNameError struct {
	Name  string
	Names []string
}

func (e *HiveNameError) Error() string { return fmt.Sprintf("no Hive entry named %q", e.Name) }

type HiveEntry struct {
	Name        string   `yaml:"name"`
	Type        string   `yaml:"type"`
	Version     string   `yaml:"version"`
	Path        string   `yaml:"path"`
	Description string   `yaml:"description"`
	Files       []string `yaml:"files"`
	metadata    *yaml.Node
}

// HiveCatalog retains the index and its published commit without reading any
// entry files. Entries and package acquisition use that same snapshot.
type HiveCatalog struct {
	commit  string
	entries []HiveEntry
}

func hiveHTTPClient() *http.Client {
	return &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
}

func ReadHiveCatalog(ctx context.Context) (HiveCatalog, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	client := hiveHTTPClient()
	refs, err := readHiveObject(ctx, client, hiveRefs, HiveAddress, 2<<20)
	if err != nil {
		return HiveCatalog{}, err
	}
	commit, err := hivePublishedCommit(refs)
	if err != nil {
		return HiveCatalog{}, &HiveFetchError{cause: "invalid published branch advertisement", page: HiveAddress}
	}
	rawIndex, err := readHiveObject(ctx, client, hiveRaw+commit+"/index.yaml", HiveAddress, hiveIndexLimit)
	if err != nil {
		return HiveCatalog{}, err
	}
	entries, err := readHiveIndex(rawIndex)
	if err != nil {
		return HiveCatalog{}, err
	}
	return HiveCatalog{commit: commit, entries: entries}, nil
}

func (c HiveCatalog) Entries() ([]HiveEntry, error) {
	entries := make([]HiveEntry, 0, len(c.entries))
	for _, entry := range c.entries {
		if entry.supported() && sourceartifact.ValidateFlowSegment(entry.Name) == nil {
			if err := validateHiveMembers(entry); err != nil {
				return nil, err
			}
			entry.Files = slices.Clone(entry.Files)
			entries = append(entries, entry)
		}
	}
	return entries, nil
}

func (c HiveCatalog) BrowseEntries() ([]HiveBrowseEntry, error) {
	entries := make([]HiveBrowseEntry, 0, len(c.entries))
	for _, entry := range c.entries {
		if !hiveDisplayValue(entry.Type) || sourceartifact.ValidateFlowSegment(entry.Name) != nil {
			return nil, fmt.Errorf("invalid Hive entry name or type")
		}
		if !entry.supported() {
			return nil, fmt.Errorf("unsupported Hive entry type %q for %q", entry.Type, entry.Name)
		}
		row := HiveBrowseEntry{HiveEntry: entry}
		if entry.metadata == nil || entry.metadata.Decode(&row.PackageFacts) != nil {
			return nil, fmt.Errorf("invalid generated metadata for Hive entry %q", entry.Name)
		}
		if err := row.Validate(); err != nil {
			return nil, err
		}
		row.Files = slices.Clone(entry.Files)
		row.Page = c.page(entry)
		entries = append(entries, row)
	}
	return entries, nil
}

// FetchHivePackage captures listed members from one published commit; it does
// not grant filesystem or deployment authority.
func FetchHivePackage(ctx context.Context, name, platformVersion string) (Package, error) {
	if err := sourceartifact.ValidateFlowSegment(name); err != nil {
		return Package{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	catalog, err := ReadHiveCatalog(ctx)
	if err != nil {
		return Package{}, err
	}
	return catalog.FetchPackage(ctx, name, platformVersion)
}

func (c HiveCatalog) FetchPackage(ctx context.Context, name, platformVersion string) (Package, error) {
	if c.commit == "" {
		return Package{}, fmt.Errorf("a captured Hive catalog is required")
	}
	if err := sourceartifact.ValidateFlowSegment(name); err != nil {
		return Package{}, err
	}
	entry, err := c.entry(name)
	if err != nil {
		return Package{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	client := hiveHTTPClient()
	base := hiveRaw + c.commit + "/"
	members := make(map[string][]byte, len(entry.Files))
	remaining := int64(sourceartifact.MaxArtifactBytes)
	page := c.page(entry)
	for _, file := range entry.Files {
		body, err := readHiveObject(ctx, client, base+entry.Path+"/"+file, page, min(remaining, sourceartifact.MaxMemberBytes))
		if err != nil {
			return Package{}, err
		}
		members[file] = body
		remaining -= int64(len(body))
	}
	pkg, err := AdmitPackage(name, members, platformVersion)
	if err != nil {
		return Package{}, err
	}
	if manifest := pkg.Manifest(); manifest.Kind().String() != entry.Type || manifest.Version != entry.Version {
		return Package{}, fmt.Errorf("Hive index kind or version disagrees with the manifest of %q", name)
	}
	return pkg, nil
}

func (c HiveCatalog) page(entry HiveEntry) string {
	return HiveAddress + "/tree/" + c.commit + "/" + entry.Path
}

func readHiveIndex(raw []byte) ([]HiveEntry, error) {
	var index struct {
		Entries []yaml.Node `yaml:"entries"`
	}
	snapshot, err := yamlsource.Load(raw)
	if err != nil || snapshot.Decode(&index) != nil || index.Entries == nil || len(index.Entries) > sourceartifact.MaxMembers {
		return nil, fmt.Errorf("invalid Hive index")
	}
	seen := make(map[string]bool, len(index.Entries))
	entries := make([]HiveEntry, len(index.Entries))
	for i := range index.Entries {
		entry, node := &entries[i], &index.Entries[i]
		if err := node.Decode(entry); err != nil {
			return nil, fmt.Errorf("invalid Hive index")
		}
		// Import reads only the acquisition fields; browse uses generated facts
		// from this same snapshot without loading any package files.
		entry.metadata = node
		if err := sourceartifact.ValidateFlowSegment(entry.Name); err != nil {
			continue
		}
		if seen[entry.Name] {
			return nil, fmt.Errorf("Hive entry %q is listed more than once", entry.Name)
		}
		seen[entry.Name] = true
	}
	return entries, nil
}

func (c HiveCatalog) entry(name string) (HiveEntry, error) {
	var names []string
	for _, entry := range c.entries {
		if sourceartifact.ValidateFlowSegment(entry.Name) != nil {
			continue
		}
		if entry.Name == name {
			if !entry.supported() {
				return HiveEntry{}, fmt.Errorf("Hive entry %q has an unsupported type", name)
			}
			return entry, validateHiveMembers(entry)
		}
		if entry.supported() {
			names = append(names, entry.Name)
		}
	}
	return HiveEntry{}, &HiveNameError{Name: name, Names: names}
}

func (e HiveEntry) supported() bool { return e.Type == "flow" || e.Type == "provider" }

func validateHiveMembers(entry HiveEntry) error {
	category, name, nested := strings.Cut(entry.Path, "/")
	if err := sourceartifact.ValidateLabel(entry.Path); err != nil || !nested || name != entry.Name {
		return fmt.Errorf("Hive entry %q must be in a directory immediately inside a category folder", entry.Name)
	}
	if category == "built-in" {
		return fmt.Errorf("Hive entry %q cannot use the reserved built-in category folder", entry.Name)
	}
	if len(entry.Files) > sourceartifact.MaxMembers {
		return fmt.Errorf("Hive entry %q exceeds the file limit", entry.Name)
	}
	seen := map[string]bool{}
	for _, label := range entry.Files {
		folded := strings.ToLower(label)
		if err := sourceartifact.ValidateLabel(label); err != nil || seen[folded] {
			return fmt.Errorf("Hive entry %q has an invalid or repeated file path", entry.Name)
		}
		seen[folded] = true
	}
	if !seen["manifest.yaml"] {
		return fmt.Errorf("Hive entry %q does not list a manifest", entry.Name)
	}
	return nil
}

func readHiveObject(ctx context.Context, client *http.Client, address, page string, limit int64) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, &HiveFetchError{cause: "invalid file address", page: page}
	}
	request.Header.Set("Cache-Control", "no-cache")
	response, err := client.Do(request)
	if err != nil {
		cause := "network request failed"
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			cause = "request canceled or timed out"
		}
		return nil, &HiveFetchError{cause: cause, page: page}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		cause := fmt.Sprintf("HTTP %d", response.StatusCode)
		switch {
		case response.StatusCode == http.StatusTooManyRequests || response.StatusCode == http.StatusForbidden &&
			(response.Header.Get("X-RateLimit-Remaining") == "0" || response.Header.Get("Retry-After") != ""):
			cause = "rate limit"
		case response.StatusCode == http.StatusNotFound:
			cause = "published file or branch not found"
		}
		return nil, &HiveFetchError{cause: cause, page: page}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(body)) > limit {
		return nil, &HiveFetchError{cause: "file could not be read within the byte limit", page: page}
	}
	return body, nil
}

// Git smart HTTP v0 advertises ref names in length-prefixed packets.
func hivePublishedCommit(raw []byte) (string, error) {
	advertisement, ok := strings.CutPrefix(string(raw), "001e# service=git-upload-pack\n0000")
	if !ok {
		return "", fmt.Errorf("missing git-upload-pack service header")
	}
	var commit string
	for len(advertisement) >= 4 {
		size, err := strconv.ParseUint(advertisement[:4], 16, 16)
		if err != nil || size > uint64(len(advertisement)) {
			break
		}
		if size == 0 && len(advertisement) == 4 && commit != "" {
			return commit, nil
		}
		if size < 4 {
			break
		}
		packet := advertisement[4:size]
		advertisement = advertisement[size:]
		fields := strings.Fields(strings.SplitN(packet, "\x00", 2)[0])
		if len(fields) == 2 && fields[1] == hiveMain {
			if commit != "" || !validHiveObjectID(fields[0]) {
				break
			}
			commit = fields[0]
		}
	}
	return "", fmt.Errorf("missing or malformed published main ref")
}

func validHiveObjectID(value string) bool {
	if len(value) != 40 || value == strings.Repeat("0", 40) {
		return false
	}
	for _, c := range value {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}
