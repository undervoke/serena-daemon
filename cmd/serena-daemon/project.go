package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	yaml "go.yaml.in/yaml/v4"
)

// projectRoot maps any path inside a work tree to its realpath Git root, the
// instance key; a worktree is its own key.
func projectRoot(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(absolute)
	if err != nil {
		return "", &codedError{"no_project", fmt.Sprintf("%s is not accessible: %v", absolute, err)}
	}
	dir := absolute
	if !info.IsDir() {
		dir = filepath.Dir(absolute)
	}
	output, err := exec.Command("git", "-C", dir, "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", &codedError{"no_project", fmt.Sprintf("%s is not inside a Git work tree; Serena is not started", absolute)}
	}
	root, err := filepath.EvalSymlinks(strings.TrimSpace(string(output)))
	if err != nil {
		return "", &codedError{"no_project", fmt.Sprintf("Git root of %s is not accessible: %v", absolute, err)}
	}
	return root, nil
}

type layout struct {
	state      string
	serenaHome string
}

// projectFolder is where Serena keeps a daemon-created project: the
// configured project_serena_folder_location expanded with $projectDir.
func (l layout) projectFolder(root string) string {
	return filepath.Join(l.state, "projects", root, ".serena")
}

// ensureSerenaConfig sets the daemon-owned keys, keeping everything else.
func (l layout) ensureSerenaConfig() error {
	if err := os.MkdirAll(l.serenaHome, 0o700); err != nil {
		return err
	}
	path := filepath.Join(l.serenaHome, "serena_config.yml")
	current := map[string]any{}
	if data, err := os.ReadFile(path); err == nil {
		if err := yaml.Unmarshal(data, &current); err != nil {
			return fmt.Errorf("%s is not valid YAML: %v", path, err)
		}
		if current == nil {
			current = map[string]any{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Serena refuses a configuration without a projects key; it maintains
	// the list itself.
	if _, ok := current["projects"]; !ok {
		current["projects"] = []string{}
	}
	for key, value := range map[string]any{
		"agent_interface":                "tools",
		"gui_log_window":                 false,
		"web_dashboard":                  false,
		"project_serena_folder_location": filepath.Join(l.state, "projects") + "$projectDir/.serena",
		"excluded_tools":                 backendExcludedTools, // written every startup so existing installs reset
		"included_optional_tools":        backendOptionalTools,
		"fixed_tools":                    []string{},
	} {
		current[key] = value
	}
	out, err := yaml.Marshal(current)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, out)
}

// projectPolicy is the effective project configuration a generation runs with.
// Snapshot identifies the bytes of the template and project.local.yml it was
// read from, so any setting change starts a new generation, comments included.
type projectPolicy struct {
	Languages []string `json:"languages"`
	ReadOnly  bool     `json:"read_only,omitempty"`
	Excluded  []string `json:"excluded_tools,omitempty"`
	Snapshot  string   `json:"-"`
	template  []byte
}

func (p projectPolicy) equal(other projectPolicy) bool {
	return p.Snapshot == other.Snapshot
}

// repoKey is the realpath Git common directory, which every worktree of one
// repository shares; it keys the repository template.
func repoKey(root string) (string, error) {
	output, err := exec.Command("git", "-C", root, "rev-parse", "--path-format=absolute", "--git-common-dir").Output()
	if err != nil {
		return "", fmt.Errorf("find the Git common directory of %s: %v", root, err)
	}
	return filepath.EvalSymlinks(strings.TrimSpace(string(output)))
}

// templatePath is the repository's project.yml, the one file a user edits to
// configure Serena for every worktree. Each worktree's own project.yml is a
// copy the daemon rewrites from it, because Serena reads only a per-root folder;
// worktree-only settings go in project.local.yml, which Serena merges over it.
func (l layout) templatePath(repo string) string {
	return filepath.Join(l.state, "repos", repo, "project.yml")
}

// ensureProject materializes root's Serena project from its repository template
// (Serena itself creates it on first use) and returns the effective policy.
func (l layout) ensureProject(ctx context.Context, root, serena, node string) (projectPolicy, error) {
	repo, err := repoKey(root)
	if err != nil {
		return projectPolicy{}, err
	}
	folder := l.projectFolder(root)
	_, err = os.Stat(folder)
	exists := err == nil
	if !exists {
		if info, err := os.Stat(filepath.Join(root, ".serena")); err == nil && info.IsDir() {
			return projectPolicy{}, &codedError{"conflict", fmt.Sprintf("%s has its own .serena folder, which Serena would use; serena-daemon does not use or change a user-owned Serena project. Move or remove it to let serena-daemon manage this project", root)}
		}
	}
	templatePath := l.templatePath(repo)
	template, err := os.ReadFile(templatePath)
	if errors.Is(err, os.ErrNotExist) {
		template, err = os.ReadFile(filepath.Join(folder, "project.yml"))
		if errors.Is(err, os.ErrNotExist) {
			if err = l.createProject(ctx, root, serena, node); err != nil {
				return projectPolicy{}, err
			}
			template, err = os.ReadFile(filepath.Join(folder, "project.yml"))
		}
		if err == nil {
			err = os.MkdirAll(filepath.Dir(templatePath), 0o700)
		}
		if err == nil {
			err = writeFileAtomic(templatePath, template)
		}
	}
	if err != nil {
		return projectPolicy{}, err
	}
	base, err := parseProjectYAML(templatePath, template)
	if err != nil {
		return projectPolicy{}, err
	}
	normalizeLanguageAliases(base)
	if !exists {
		if err := os.MkdirAll(folder, 0o700); err != nil {
			return projectPolicy{}, err
		}
		l.seedCaches(repo, folder, base)
	}
	return effectivePolicy(root, template, base, folder)
}

// createProject lets Serena write root's project.yml with its own language
// choice; each newline answers its per-language question with the default, no.
func (l layout) createProject(ctx context.Context, root, serena, node string) error {
	command := exec.CommandContext(ctx, serena, "project", "create", root)
	command.Env = l.serenaEnv(node)
	command.WaitDelay = 5 * time.Second
	command.Stdin = strings.NewReader(strings.Repeat("\n", 1000))
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("serena project create failed: %v: %s", err, trimTail(string(output), 2000))
	}
	folder := l.projectFolder(root)
	if _, err := os.Stat(filepath.Join(folder, "project.yml")); err != nil {
		return fmt.Errorf("serena project create did not write %s; check project_serena_folder_location", folder)
	}
	return nil
}

// materialize writes the policy's template bytes as root's project.yml just
// before its generation starts, when no other Serena of root reads or writes it.
func (l layout) materialize(root string, policy projectPolicy) error {
	return writeFileAtomic(filepath.Join(l.projectFolder(root), "project.yml"), policy.template)
}

func rawCacheName(language string) string {
	return filepath.Join("cache", language, "raw_document_symbols.pkl")
}

// keepSeeds snapshots root's Go raw cache into its repository's seed store.
// Serena rewrites caches in place, so copy only while no Serena of root runs.
func (l layout) keepSeeds(repo, root string) {
	l.copyRawCache(filepath.Join(l.projectFolder(root), rawCacheName("go")),
		filepath.Join(filepath.Dir(l.templatePath(repo)), "seeds", rawCacheName("go")))
}

// seedCaches starts a new worktree from its repository's Go seed; without one
// Serena indexes from scratch. The raw cache holds no file paths, so a copy is
// valid under a new root, and Serena reuses an entry only while its relative
// path and content hash match. The processed cache (absolute paths) is never copied.
func (l layout) seedCaches(repo, folder string, base map[string]any) {
	if slices.Contains(languageList(base), "go") {
		l.copyRawCache(filepath.Join(filepath.Dir(l.templatePath(repo)), "seeds", rawCacheName("go")),
			filepath.Join(folder, rawCacheName("go")))
	}
}

func (l layout) copyRawCache(source, target string) {
	data, err := os.ReadFile(source)
	if err != nil {
		return
	}
	if os.MkdirAll(filepath.Dir(target), 0o700) == nil {
		writeFileAtomic(target, data)
	}
}

// parseProjectYAML reads one Serena project file; empty content reads as no settings.
func parseProjectYAML(path string, data []byte) (map[string]any, error) {
	document := map[string]any{}
	if err := yaml.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("%s is not valid YAML: %v", path, err)
	}
	if document == nil {
		return map[string]any{}, nil
	}
	return document, nil
}

// languageList returns a configuration's language servers as Serena keys
// them: lowercased, with javascript meaning typescript.
func languageList(document map[string]any) []string {
	entries, _ := document["language_servers"].([]any)
	var languages []string
	for _, entry := range entries {
		language := strings.ToLower(fmt.Sprint(entry))
		if language == "javascript" {
			language = "typescript"
		}
		languages = append(languages, language)
	}
	return languages
}

// normalizeLanguageAliases mirrors Serena's per-file backward compatibility, turning "language"/"languages"
// into language_servers in each file before project.local.yml merges, so a local alias override is not hidden.
func normalizeLanguageAliases(d map[string]any) {
	_, hasServers := d["language_servers"]
	_, hasLangs := d["languages"]
	if lang, ok := d["language"]; ok && !hasServers && !hasLangs {
		d["language_servers"] = []any{lang}
		delete(d, "language")
	}
	if langs, ok := d["languages"]; ok && !hasServers {
		d["language_servers"] = langs
		delete(d, "languages")
	}
}

// effectivePolicy merges project.local.yml over the template key by key as Serena does;
// an empty language list is left to Serena, which serves the manual and fails only unsupported lookups.
func effectivePolicy(root string, template []byte, base map[string]any, folder string) (projectPolicy, error) {
	localPath := filepath.Join(folder, "project.local.yml")
	local, err := os.ReadFile(localPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return projectPolicy{}, err
	}
	overrides, err := parseProjectYAML("project.local.yml of "+root, local)
	if err != nil {
		return projectPolicy{}, err
	}
	normalizeLanguageAliases(overrides)
	merged := maps.Clone(base)
	maps.Copy(merged, overrides)
	languages := languageList(merged)
	readOnly, _ := merged["read_only"].(bool)
	entries, _ := merged["excluded_tools"].([]any)
	var excluded []string
	for _, entry := range entries {
		excluded = append(excluded, fmt.Sprint(entry))
	}
	t, o := sha256.Sum256(template), sha256.Sum256(local)
	return projectPolicy{Languages: languages, ReadOnly: readOnly, Excluded: excluded,
		Snapshot: hex.EncodeToString(t[:]) + hex.EncodeToString(o[:]), template: template}, nil
}

// serenaEnv points Serena at the daemon's home and puts the bound node first,
// because Serena installs and runs the TS, Vue, and Svelte servers with it.
func (l layout) serenaEnv(node string) []string {
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "SERENA_HOME=") || strings.HasPrefix(entry, "PATH=")
	})
	path := os.Getenv("PATH")
	if node != "" {
		path = filepath.Dir(node) + string(os.PathListSeparator) + path
	}
	return append(env, "SERENA_HOME="+l.serenaHome, "PATH="+path)
}
