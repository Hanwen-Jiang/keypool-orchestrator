package schemas

import "embed"

// Files contains the canonical versioned contract schemas.
//
//go:embed v1/*.schema.json
var Files embed.FS
