package packartifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

// ImportEmbeddedPack copies the captured provider directory. The copy, not a
// separate imports record, is the selected flow's provider declaration.
func ImportEmbeddedPack(projectRoot, key string, embedded *PlatformPackInventory) (bool, error) {
	if projectRoot == "" {
		return false, fmt.Errorf("selected flow directory is required")
	}
	if embedded == nil || embedded.SelectionMode() != SelectionEmbedded {
		return false, fmt.Errorf("embedded provider inventory is required")
	}
	pkg, ok, err := embedded.EmbeddedPackage(key)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("provider %q is unavailable; see swarm hive --category built-in", key)
	}
	return ImportPackage(context.Background(), projectRoot, pkg)
}

func CheckImportFlow(root string) error {
	selected, err := openAdmittedArtifactRoot(root)
	if err != nil {
		return err
	}
	return errors.Join(requireImportFlow(selected), selected.close())
}

func requireImportFlow(root *admittedArtifactRoot) error {
	manifest, err := root.readRegularFile(packmodel.ManifestFileName)
	if err != nil {
		return err
	}
	if _, err := packmodel.ParseManifestAt(manifest, packmodel.ManifestFileName, packmodel.DirectoryFlow); err != nil {
		return err
	}
	children, err := root.readDir(".")
	if err != nil {
		return err
	}
	for _, entry := range children {
		if _, providerBody := packmodel.BodyRoleForFile(entry.Name()); providerBody {
			return fmt.Errorf("select a flow directory, not a provider directory")
		}
	}
	return nil
}

func ImportPackage(ctx context.Context, projectRoot string, pkg Package) (bool, error) {
	if err := pkg.requireImportable(); err != nil {
		return false, err
	}
	root, err := filepath.Abs(projectRoot)
	if err != nil {
		return false, err
	}
	transaction, err := acquireProjectPackTransaction(root, true)
	if err != nil {
		return false, err
	}
	changed, importErr := importPackageLocked(ctx, pkg, transaction)
	return changed, errors.Join(importErr, transaction.close())
}

func importPackageLocked(ctx context.Context, pkg Package, transaction *projectPackTransaction) (bool, error) {
	if err := requireImportFlow(transaction.root); err != nil {
		return false, err
	}
	key, members := pkg.Name(), pkg.members()
	writer := transaction.writerRoot
	if info, err := writer.Lstat(key); err == nil {
		if info.IsDir() {
			equal, err := directoryMatches(transaction.root, key, members)
			if err == nil && equal {
				return false, nil
			}
		}
		return false, existingPackageError(transaction, pkg)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	if err := writer.Mkdir(".swarm", 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return false, err
	}
	state, err := writer.Lstat(".swarm")
	if err != nil {
		return false, err
	}
	if !state.IsDir() || state.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("import staging requires a real .swarm directory")
	}
	if err := publishProjectMembers(ctx, writer, filepath.Join(".swarm", ".pack-import-"), key, members, nil); err != nil {
		return false, err
	}
	return true, nil
}

func directoryMatches(root *admittedArtifactRoot, target string, members map[string][]byte) (bool, error) {
	directories := map[string]bool{}
	for name := range members {
		for dir := filepath.Dir(filepath.FromSlash(name)); dir != "." && !directories[dir]; dir = filepath.Dir(dir) {
			directories[dir] = true
		}
	}
	seen := 0
	var visit func(string) (bool, error)
	visit = func(relative string) (bool, error) {
		children, err := root.readDir(filepath.Join(target, relative))
		if err != nil {
			return false, err
		}
		for _, child := range children {
			name := filepath.Join(relative, child.Name())
			if child.IsDir() && directories[name] {
				if equal, err := visit(name); err != nil || !equal {
					return false, err
				}
				continue
			}
			expected, ok := members[filepath.ToSlash(name)]
			if !ok || !child.Type().IsRegular() {
				return false, nil
			}
			body, err := readProjectMember(root, filepath.Join(target, name), int64(len(expected))+1)
			if err != nil || !bytes.Equal(body, expected) {
				return false, err
			}
			seen++
		}
		return true, nil
	}
	equal, err := visit(".")
	return equal && seen == len(members), err
}

func readProjectMember(root *admittedArtifactRoot, label string, limit int64) ([]byte, error) {
	file, err := root.openRegularFile(label)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, limit))
}

func existingPackageError(transaction *projectPackTransaction, pkg Package) error {
	name, manifest := pkg.Name(), pkg.Manifest()
	old := "unknown"
	if raw, err := readProjectMember(transaction.root, filepath.Join(name, "manifest.yaml"), sourceartifact.MaxMemberBytes+1); err == nil && len(raw) <= sourceartifact.MaxMemberBytes {
		for _, kind := range []packmodel.DirectoryKind{manifest.Kind(), packmodel.DirectoryFlow, packmodel.DirectoryProvider} {
			if local, err := packmodel.ParseManifestAt(raw, "manifest.yaml", kind); err == nil {
				old = local.Version
				break
			}
		}
	}
	detail := fmt.Sprintf("%s already exists (local version %s, available version %s); import will not overwrite it", name, old, manifest.Version)
	if old == manifest.Version {
		detail += "; the local copy was edited"
	}
	writer := transaction.writerRoot
	if state, err := writer.Lstat(".swarm"); err != nil && !errors.Is(err, fs.ErrNotExist) || err == nil && !state.IsDir() {
		return fmt.Errorf("%s; .swarm is not a usable backup directory", detail)
	}
	prefix := ".swarm/" + name + "-" + old
	for index := 0; index < 1000; index++ {
		backup := prefix
		if index > 0 {
			backup = fmt.Sprintf("%s-%d", prefix, index)
		}
		if _, err := writer.Lstat(backup); errors.Is(err, fs.ErrNotExist) {
			root := "'" + strings.ReplaceAll(transaction.stateRoot, "'", "'\\''") + "'"
			return fmt.Errorf("%s. To compare copies: (cd %s && mkdir -p .swarm && mv %s %s && swarm import %s && diff -r %s %s)",
				detail, root, name, backup, name, backup, name)
		} else if err != nil {
			break
		}
	}
	return fmt.Errorf("%s; no free backup name was verified", detail)
}

func ScaffoldPackage(ctx context.Context, destination string, pkg Package, configure func(*os.Root) error) error {
	if pkg.source == nil || pkg.Manifest().Kind() != packmodel.DirectoryFlow {
		return fmt.Errorf("scaffolding requires an admitted flow package")
	}
	parent, leaf := filepath.Dir(destination), filepath.Base(destination)
	if err := sourceartifact.ValidateFlowSegment(leaf); err != nil {
		return err
	}
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return err
	}
	transaction, err := acquireProjectPackTransaction(parent, true)
	if err != nil {
		return err
	}
	return errors.Join(scaffoldPackageLocked(ctx, transaction, leaf, pkg, configure), transaction.close())
}

func scaffoldPackageLocked(ctx context.Context, transaction *projectPackTransaction, leaf string, pkg Package, configure func(*os.Root) error) error {
	writer := transaction.writerRoot
	if _, err := writer.Lstat(leaf); err == nil {
		return fmt.Errorf("scaffold destination already exists: %s", leaf)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return publishProjectMembers(ctx, writer, ".swarm-scaffold-", leaf, pkg.members(), configure)
}

func publishProjectMembers(ctx context.Context, writer *os.Root, stagePrefix, destination string, members map[string][]byte, configure func(*os.Root) error) (err error) {
	temporary, err := createProjectPackTempDirectory(writer, stagePrefix)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, writer.RemoveAll(temporary)) }()
	for name, body := range members {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writer.MkdirAll(filepath.Join(temporary, filepath.Dir(name)), 0o700); err != nil {
			return err
		}
		if err := writer.WriteFile(filepath.Join(temporary, name), body, 0o644); err != nil {
			return err
		}
	}
	if configure != nil {
		staged, err := writer.OpenRoot(temporary)
		if err != nil {
			return err
		}
		if err := errors.Join(configure(staged), staged.Close()); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writer.Rename(temporary, destination)
}

func createProjectPackTempDirectory(root *os.Root, prefix string) (string, error) {
	for range 100 {
		var random [16]byte
		if _, err := rand.Read(random[:]); err != nil {
			return "", err
		}
		name := prefix + hex.EncodeToString(random[:])
		if err := root.Mkdir(name, 0o700); err == nil {
			return name, nil
		} else if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
	}
	return "", fmt.Errorf("exhausted temporary provider directory names")
}
