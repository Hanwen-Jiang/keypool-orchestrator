package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const maxScannedLineBytes = 4 << 20
const gitScanTimeout = 2 * time.Minute

type ScanOptions struct {
	UseIgnoreFile bool
}

type Finding struct {
	Path   string
	Line   int
	RuleID string
}

func (finding Finding) String() string {
	return fmt.Sprintf("%s:%d %s", filepath.ToSlash(finding.Path), finding.Line, finding.RuleID)
}

type contentRule struct {
	id         string
	pattern    *regexp.Regexp
	valueGroup int
}

type ignoreRule struct {
	pattern string
	ruleID  string
}

const secretIdentifierPattern = `[A-Za-z0-9_.-]*(?:api[_-]?key|access[_-]?token|auth[_-]?token|token|password|passwd|secret|admin[_-]?key|auth[_-]?code)[A-Za-z0-9_.-]*`
const scalarSecretValuePattern = `([A-Za-z0-9_./:+@-]{8,})`

var contentRules = []contentRule{
	{
		id: "private-key",
		pattern: regexp.MustCompile(
			`-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----`,
		),
	},
	{
		id: "credentialed-proxy",
		pattern: regexp.MustCompile(
			`(?i)(?:https?|socks5h?|hysteria2)://[^\s/@:]+:[^\s/@]+@[^\s/]+`,
		),
	},
	{
		id: "raw-upstream-key",
		pattern: regexp.MustCompile(
			`\bsk-[A-Za-z0-9_-]{20,}\b`,
		),
	},
	{
		id: "mailbox-identity",
		pattern: regexp.MustCompile(
			`(?i)(?:mailbox|email_address|recipient_address)["']?\s*[:=]\s*["']?([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})`,
		),
	},
	{
		id: "cookie-material",
		pattern: regexp.MustCompile(
			`(?i)["']?(?:storage_state|session_cookie|cookies)["']?\s*:`,
		),
	},
	{
		id: "assignment-secret",
		pattern: regexp.MustCompile(
			`(?i)["']` + secretIdentifierPattern + `["']\s*:\s*["']?` + scalarSecretValuePattern,
		),
		valueGroup: 1,
	},
	{
		id: "assignment-secret",
		pattern: regexp.MustCompile(
			`(?i)^\s*(?:(?:export|const|let|var)\s+)?` + secretIdentifierPattern + `\s*(?::=|=)\s*["']?` + scalarSecretValuePattern,
		),
		valueGroup: 1,
	},
	{
		id: "assignment-secret",
		pattern: regexp.MustCompile(
			`(?i)^\s*` + secretIdentifierPattern + `\s*:\s*["']?` + scalarSecretValuePattern,
		),
		valueGroup: 1,
	},
	{
		id:      "github-token",
		pattern: regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{36,}\b`),
	},
	{
		id:      "cloud-access-key",
		pattern: regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	},
	{
		id: "bearer-token",
		pattern: regexp.MustCompile(
			`(?i)authorization["']?\s*[:=]\s*["']?bearer\s+[A-Za-z0-9._-]{16,}`,
		),
	},
}

var sourceExpressionPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$`)

var dependencyDirectories = map[string]struct{}{
	".git":          {},
	".mypy_cache":   {},
	".pytest_cache": {},
	".ruff_cache":   {},
	".venv":         {},
	".worktrees":    {},
	"__pycache__":   {},
	"node_modules":  {},
	"venv":          {},
}

var forbiddenRuntimeDirectories = map[string]struct{}{
	".browsers":          {},
	"artifacts":          {},
	"captchas":           {},
	"data":               {},
	"diagnostic-bundles": {},
	"logs":               {},
	"reports":            {},
	"results":            {},
	"run":                {},
	"screenshots":        {},
}

func Scan(root string, options ScanOptions) ([]Finding, error) {
	absoluteRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve scan root: %w", err)
	}
	rootInfo, err := os.Stat(absoluteRoot)
	if err != nil {
		return nil, fmt.Errorf("stat scan root: %w", err)
	}
	ignoreRules := []ignoreRule{}
	if options.UseIgnoreFile && rootInfo.IsDir() {
		ignoreRules, err = loadIgnoreRules(filepath.Join(absoluteRoot, ".secretignore"))
		if err != nil {
			return nil, err
		}
	}

	findings := make([]Finding, 0)
	err = filepath.WalkDir(absoluteRoot, func(current string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(absoluteRoot, current)
		if err != nil {
			return err
		}
		if relative == "." {
			if !rootInfo.IsDir() {
				relative = filepath.Base(absoluteRoot)
			} else {
				return nil
			}
		}
		relative = filepath.ToSlash(relative)

		if entry.IsDir() {
			if _, skip := dependencyDirectories[entry.Name()]; skip {
				return filepath.SkipDir
			}
			if relative == "secrets" {
				finding := Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
				if !ignored(finding, ignoreRules) {
					findings = append(findings, finding)
				}
				return filepath.SkipDir
			}
			if forbiddenRuntimeDirectory(entry.Name()) {
				finding := Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
				if !ignored(finding, ignoreRules) {
					findings = append(findings, finding)
				}
				return filepath.SkipDir
			}
			return nil
		}

		if entry.Type()&os.ModeSymlink != 0 {
			target, err := filepath.EvalSymlinks(current)
			if err != nil || !withinRoot(absoluteRoot, target) {
				finding := Finding{Path: relative, Line: 1, RuleID: "symlink-escape"}
				if !ignored(finding, ignoreRules) {
					findings = append(findings, finding)
				}
			}
			return nil
		}

		if forbiddenRuntimeFile(entry.Name()) {
			finding := Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
			if !ignored(finding, ignoreRules) {
				findings = append(findings, finding)
			}
		}
		fileFindings, err := scanFile(current, relative, ignoreRules)
		if err != nil {
			return err
		}
		findings = append(findings, fileFindings...)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", root, err)
	}
	sortFindings(findings)
	return findings, nil
}

func scanFile(filePath, relativePath string, ignoreRules []ignoreRule) ([]Finding, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	return scanReader(file, relativePath, ignoreRules)
}

func scanReader(reader io.Reader, relativePath string, ignoreRules []ignoreRule) ([]Finding, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), maxScannedLineBytes)
	findings := make([]Finding, 0)
	lineNumber := 0
	for scanner.Scan() {
		lineNumber++
		line := scanner.Text()
		if strings.IndexByte(line, 0) >= 0 {
			return findings, nil
		}
		for _, rule := range contentRules {
			indexes := rule.pattern.FindStringSubmatchIndex(line)
			if indexes == nil {
				continue
			}
			if rule.valueGroup > 0 {
				groupOffset := rule.valueGroup * 2
				if groupOffset+1 < len(indexes) && indexes[groupOffset] >= 0 {
					valueStart := indexes[groupOffset]
					value := line[valueStart:indexes[groupOffset+1]]
					if inertValue(value) || inertSourceExpression(relativePath, line, valueStart, value) {
						continue
					}
				}
			}
			finding := Finding{Path: relativePath, Line: lineNumber, RuleID: rule.id}
			if !ignored(finding, ignoreRules) {
				findings = append(findings, finding)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return findings, nil
}

func ScanGitWorkingTree(root string, options ScanOptions) ([]Finding, error) {
	scanRoot, gitRoot, prefix, err := resolveGitRoots(root)
	if err != nil {
		return nil, err
	}
	ignoreRules, err := scanIgnoreRules(scanRoot, options)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), gitScanTimeout)
	defer cancel()
	arguments := []string{"-C", gitRoot, "ls-files", "-z"}
	if prefix != "" {
		arguments = append(arguments, "--", prefix)
	}
	output, err := exec.CommandContext(ctx, "git", arguments...).Output()
	if err != nil {
		return nil, fmt.Errorf("list tracked files: %w", err)
	}
	findings := make([]Finding, 0)
	for _, encodedPath := range bytes.Split(output, []byte{0}) {
		if len(encodedPath) == 0 {
			continue
		}
		gitPath := filepath.ToSlash(string(encodedPath))
		relative, ok := relativeToScanRoot(gitPath, prefix)
		if !ok || skipDependencyPath(relative) {
			continue
		}
		current := filepath.Join(gitRoot, filepath.FromSlash(gitPath))
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("inspect tracked path %q: %w", relative, err)
		}
		if pathFinding := forbiddenPathFinding(relative); pathFinding != nil && !ignored(*pathFinding, ignoreRules) {
			findings = append(findings, *pathFinding)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			target, err := filepath.EvalSymlinks(current)
			if err != nil || !withinRoot(scanRoot, target) {
				finding := Finding{Path: relative, Line: 1, RuleID: "symlink-escape"}
				if !ignored(finding, ignoreRules) {
					findings = append(findings, finding)
				}
			}
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		fileFindings, err := scanFile(current, relative, ignoreRules)
		if err != nil {
			return nil, fmt.Errorf("scan tracked path %q: %w", relative, err)
		}
		findings = append(findings, fileFindings...)
	}
	sortFindings(findings)
	return findings, nil
}

func ScanGitHistory(root string, options ScanOptions) ([]Finding, error) {
	scanRoot, gitRoot, prefix, err := resolveGitRoots(root)
	if err != nil {
		return nil, err
	}
	ignoreRules, err := scanIgnoreRules(scanRoot, options)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), gitScanTimeout)
	defer cancel()
	commitOutput, err := exec.CommandContext(ctx, "git", "-C", gitRoot, "rev-list", "--all").Output()
	if err != nil {
		return nil, fmt.Errorf("list Git history: %w", err)
	}
	seen := make(map[string]struct{})
	findings := make([]Finding, 0)
	for _, commit := range strings.Fields(string(commitOutput)) {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("scan Git history: %w", err)
		}
		treeOutput, err := exec.CommandContext(
			ctx,
			"git",
			"-C",
			gitRoot,
			"ls-tree",
			"-r",
			"-z",
			"--full-tree",
			commit,
		).Output()
		if err != nil {
			return nil, fmt.Errorf("list Git tree %s: %w", commit, err)
		}
		for _, record := range bytes.Split(treeOutput, []byte{0}) {
			if len(record) == 0 {
				continue
			}
			metadataAndPath := bytes.SplitN(record, []byte{'\t'}, 2)
			if len(metadataAndPath) != 2 {
				return nil, fmt.Errorf("parse Git tree %s entry", commit)
			}
			metadata := strings.Fields(string(metadataAndPath[0]))
			if len(metadata) != 3 || metadata[1] != "blob" {
				continue
			}
			objectID := metadata[2]
			gitPath := filepath.ToSlash(string(metadataAndPath[1]))
			relative, ok := relativeToScanRoot(gitPath, prefix)
			if !ok || skipDependencyPath(relative) {
				continue
			}
			key := objectID + "\x00" + relative
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			displayPath := "git-history/" + objectID + "/" + relative
			if pathFinding := forbiddenPathFinding(relative); pathFinding != nil && !ignored(*pathFinding, ignoreRules) {
				pathFinding.Path = displayPath
				findings = append(findings, *pathFinding)
			}
			blobFindings, err := scanGitBlob(ctx, gitRoot, objectID, relative, ignoreRules)
			if err != nil {
				return nil, err
			}
			for _, finding := range blobFindings {
				finding.Path = displayPath
				findings = append(findings, finding)
			}
		}
	}
	sortFindings(findings)
	return findings, nil
}

func scanGitBlob(
	ctx context.Context,
	gitRoot string,
	objectID string,
	relativePath string,
	ignoreRules []ignoreRule,
) ([]Finding, error) {
	command := exec.CommandContext(ctx, "git", "-C", gitRoot, "cat-file", "blob", objectID)
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("open Git blob %s: %w", objectID, err)
	}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("read Git blob %s: %w", objectID, err)
	}
	findings, scanErr := scanReader(stdout, relativePath, ignoreRules)
	_, drainErr := io.Copy(io.Discard, stdout)
	waitErr := command.Wait()
	if scanErr != nil {
		return nil, fmt.Errorf("scan Git blob %s at %q: %w", objectID, relativePath, scanErr)
	}
	if drainErr != nil {
		return nil, fmt.Errorf("drain Git blob %s: %w", objectID, drainErr)
	}
	if waitErr != nil {
		return nil, fmt.Errorf("read Git blob %s: %w: %s", objectID, waitErr, strings.TrimSpace(stderr.String()))
	}
	return findings, nil
}

func resolveGitRoots(root string) (string, string, string, error) {
	scanRoot, err := filepath.Abs(root)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve scan root: %w", err)
	}
	info, err := os.Stat(scanRoot)
	if err != nil {
		return "", "", "", fmt.Errorf("stat Git scan root: %w", err)
	}
	if !info.IsDir() {
		return "", "", "", fmt.Errorf("Git scan root must be a directory")
	}
	scanRoot, err = filepath.EvalSymlinks(scanRoot)
	if err != nil {
		return "", "", "", fmt.Errorf("canonicalize Git scan root: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), gitScanTimeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, "git", "-C", scanRoot, "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", "", "", fmt.Errorf("resolve Git repository root: %w", err)
	}
	gitRoot, err := filepath.Abs(strings.TrimSpace(string(output)))
	if err != nil {
		return "", "", "", fmt.Errorf("resolve Git top level: %w", err)
	}
	gitRoot, err = filepath.EvalSymlinks(gitRoot)
	if err != nil {
		return "", "", "", fmt.Errorf("canonicalize Git top level: %w", err)
	}
	prefix, err := filepath.Rel(gitRoot, scanRoot)
	if err != nil || prefix == ".." || strings.HasPrefix(prefix, ".."+string(filepath.Separator)) {
		return "", "", "", fmt.Errorf("scan root is outside the Git repository")
	}
	if prefix == "." {
		prefix = ""
	} else {
		prefix = filepath.ToSlash(prefix)
	}
	return scanRoot, gitRoot, prefix, nil
}

func scanIgnoreRules(scanRoot string, options ScanOptions) ([]ignoreRule, error) {
	if !options.UseIgnoreFile {
		return nil, nil
	}
	return loadIgnoreRules(filepath.Join(scanRoot, ".secretignore"))
}

func relativeToScanRoot(gitPath, prefix string) (string, bool) {
	if prefix == "" {
		return gitPath, true
	}
	if gitPath == prefix {
		return filepath.Base(gitPath), true
	}
	if !strings.HasPrefix(gitPath, prefix+"/") {
		return "", false
	}
	return strings.TrimPrefix(gitPath, prefix+"/"), true
}

func skipDependencyPath(relative string) bool {
	for _, component := range strings.Split(filepath.ToSlash(relative), "/") {
		if _, skip := dependencyDirectories[component]; skip {
			return true
		}
	}
	return false
}

func forbiddenPathFinding(relative string) *Finding {
	components := strings.Split(filepath.ToSlash(relative), "/")
	if len(components) > 0 && components[0] == "secrets" {
		return &Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
	}
	for _, component := range components[:len(components)-1] {
		if forbiddenRuntimeDirectory(component) {
			return &Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
		}
	}
	if len(components) > 0 && forbiddenRuntimeFile(components[len(components)-1]) {
		return &Finding{Path: relative, Line: 1, RuleID: "forbidden-runtime-path"}
	}
	return nil
}

func sortFindings(findings []Finding) {
	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Path != findings[j].Path {
			return findings[i].Path < findings[j].Path
		}
		if findings[i].Line != findings[j].Line {
			return findings[i].Line < findings[j].Line
		}
		return findings[i].RuleID < findings[j].RuleID
	})
}

func forbiddenRuntimeDirectory(name string) bool {
	lower := strings.ToLower(name)
	if _, forbidden := forbiddenRuntimeDirectories[lower]; forbidden {
		return true
	}
	return strings.HasPrefix(lower, ".chrome-") || strings.HasPrefix(lower, "browser-profile")
}

func forbiddenRuntimeFile(name string) bool {
	lower := strings.ToLower(name)
	if lower == ".env" || (strings.HasPrefix(lower, ".env.") && lower != ".env.example") {
		return true
	}
	if strings.HasSuffix(lower, ".pem") || strings.HasSuffix(lower, ".key") || strings.HasSuffix(lower, ".pool_state.json") {
		return true
	}
	if (strings.Contains(lower, "cookies") || strings.Contains(lower, "sessions")) &&
		(strings.HasSuffix(lower, ".json") || strings.HasSuffix(lower, ".jsonl")) {
		return true
	}
	return false
}

func inertValue(value string) bool {
	lower := strings.ToLower(strings.Trim(value, "\"'"))
	for _, prefix := range []string{"env://", "file://", "keyring://", "docker-secret://"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	if strings.Contains(lower, "example") || strings.Contains(lower, "fixture") || strings.Contains(lower, "[redacted]") {
		return true
	}
	if lower == "docker-secret" || lower == "/run/secrets" {
		return true
	}
	return strings.HasPrefix(value, "CONTRACT_") && strings.HasSuffix(value, "_VALUE")
}

func inertSourceExpression(relativePath, line string, valueStart int, value string) bool {
	switch strings.ToLower(filepath.Ext(relativePath)) {
	case ".cjs", ".go", ".java", ".js", ".jsx", ".kt", ".mjs", ".php", ".py", ".rb", ".rs", ".swift", ".ts", ".tsx":
	default:
		return false
	}
	if valueStart > 0 && strings.ContainsRune("\"'`", rune(line[valueStart-1])) {
		return false
	}
	return sourceExpressionPattern.MatchString(value)
}

func withinRoot(root, target string) bool {
	relative, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func loadIgnoreRules(ignorePath string) ([]ignoreRule, error) {
	file, err := os.Open(ignorePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open .secretignore: %w", err)
	}
	defer file.Close()

	rules := make([]ignoreRule, 0)
	scanner := bufio.NewScanner(file)
	lineNumber := 0
	for scanner.Scan() {
		lineNumber++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf(".secretignore:%d expected PATH_GLOB RULE_ID", lineNumber)
		}
		rules = append(rules, ignoreRule{pattern: filepath.ToSlash(fields[0]), ruleID: fields[1]})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read .secretignore: %w", err)
	}
	return rules, nil
}

func ignored(finding Finding, rules []ignoreRule) bool {
	for _, rule := range rules {
		if rule.ruleID != "*" && rule.ruleID != finding.RuleID {
			continue
		}
		if matchIgnorePath(rule.pattern, filepath.ToSlash(finding.Path)) {
			return true
		}
	}
	return false
}

func matchIgnorePath(pattern, value string) bool {
	if strings.HasSuffix(pattern, "/**") {
		prefix := strings.TrimSuffix(pattern, "/**")
		return value == prefix || strings.HasPrefix(value, prefix+"/")
	}
	matched, err := path.Match(pattern, value)
	return err == nil && matched
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("secretscan", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("path", ".", "path to scan")
	includeUntracked := flags.Bool("include-untracked", true, "include untracked first-party files")
	gitHistory := flags.Bool("git-history", false, "scan every reachable Git history blob")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	var findings []Finding
	var err error
	options := ScanOptions{UseIgnoreFile: true}
	if *gitHistory {
		findings, err = ScanGitHistory(*root, options)
	} else if *includeUntracked {
		findings, err = Scan(*root, options)
	} else {
		findings, err = ScanGitWorkingTree(*root, options)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "secretscan: %v\n", err)
		return 1
	}
	for _, finding := range findings {
		_, _ = fmt.Fprintln(stdout, finding.String())
	}
	if len(findings) > 0 {
		_, _ = fmt.Fprintf(stderr, "secretscan: %d finding(s)\n", len(findings))
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "PASS secret-scan findings=0")
	return 0
}
