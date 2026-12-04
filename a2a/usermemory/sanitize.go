package usermemory

import (
	"regexp"
	"strings"
)

// SanitizeEntry cleans a memory entry before a file-mode store keeps it, as
// the Hermes file provider's sanitize_memory_entry does: it strips ANSI
// escapes, carriage returns and control, zero-width, bidi and other
// invisible characters (which can smuggle text the reader doesn't see),
// neutralizes the provider's entry delimiter so one entry can't split into
// two, collapses runs of blank lines and trims. It keeps the entry's words as
// written, so prompt-tag neutralizing stays a read-side concern there as
// here. testdata/memory_entries.json is the Python function's output, and
// the provider's own tests hold it to the same file.
func SanitizeEntry(text string) string {
	if text == "" {
		return ""
	}
	cleaned := strings.ReplaceAll(text, "\r", "")
	cleaned = ansiEscape.ReplaceAllString(cleaned, "")
	cleaned = strings.Map(func(r rune) rune {
		if safeEntryRune(r) {
			return r
		}
		return -1
	}, cleaned)
	cleaned = delimiterLine.ReplaceAllString(cleaned, ";")
	for strings.Contains(cleaned, entryDelimiter) {
		cleaned = strings.ReplaceAll(cleaned, entryDelimiter, "\n;\n")
	}
	cleaned = blankRun.ReplaceAllString(cleaned, "\n\n")
	return strings.TrimFunc(cleaned, isPythonSpace)
}

const (
	// entryDelimiter separates entries in a Hermes memory file.
	entryDelimiter = "\n§\n"
	// tagBlockStart is where the Unicode tag block, and the supplementary
	// planes past it the provider strips, begin.
	tagBlockStart = 0xE0000
)

var (
	// ansiEscape is the provider's ANSI_ESCAPE_RE: 7-bit ESC sequences and
	// 8-bit CSI sequences.
	ansiEscape = regexp.MustCompile("(?:\x1b(?:[@-Z\\\\-_]|\\[[0-?]*[ -/]*[@-~])|\u009b[0-?]*[ -/]*[@-~])")
	// delimiterLine is a line holding only the section sign, padded with
	// spaces or tabs (Python's [^\S\n], which Go's RE2 spells as a class).
	delimiterLine = regexp.MustCompile(`(?m)^[\t\v\f\r\x{1c}-\x{1f} \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]*§[\t\v\f\r\x{1c}-\x{1f} \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]*$`)
	// blankRun is three or more newlines in a row.
	blankRun = regexp.MustCompile(`\n{3,}`)
)

// safeEntryRune is the provider's _is_safe_char.
func safeEntryRune(r rune) bool {
	switch {
	case r == '\t' || r == '\n':
		return true
	case r < ' ' || (r >= 0x7f && r <= 0x9f):
		return false
	case r >= 0x200b && r <= 0x200f, r >= 0x202a && r <= 0x202e, r >= 0x2060 && r <= 0x206f:
		return false
	case r == 0xfeff, r == 0x00ad, r == 0x034f, r == 0x061c, r == 0x180e, r == 0x2028, r == 0x2029, r == 0x2800:
		return false
	case r >= tagBlockStart:
		return false
	}
	return true
}
