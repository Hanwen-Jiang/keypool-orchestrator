package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const maxScannedLineBytes = 4 << 20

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
	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Path != findings[j].Path {
			return findings[i].Path < findings[j].Path
		}
		if findings[i].Line != findings[j].Line {
			return findings[i].Line < findings[j].Line
		}
		return findings[i].RuleID < findings[j].RuleID
	})
	return findings, nil
}

func scanFile(filePath, relativePath string, ignoreRules []ignoreRule) ([]Finding, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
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
	if err := flags.Parse(args); err != nil {
		return 2
	}
	_ = includeUntracked
	findings, err := Scan(*root, ScanOptions{UseIgnoreFile: true})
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
