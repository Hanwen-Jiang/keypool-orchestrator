package mcp

import "encoding/json"

const MCPProtocolVersion = "2025-06-18"

const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603
	CodeNotInitialized = -32002
)

type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type InitializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    ServerCapabilities `json:"capabilities"`
	ServerInfo      Implementation     `json:"serverInfo"`
	Instructions    string             `json:"instructions,omitempty"`
}

type ServerCapabilities struct {
	Tools ToolCapability `json:"tools"`
}

type ToolCapability struct {
	ListChanged bool `json:"listChanged"`
}

type Implementation struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type Tool struct {
	Name         string         `json:"name"`
	Description  string         `json:"description"`
	InputSchema  map[string]any `json:"inputSchema"`
	OutputSchema map[string]any `json:"outputSchema"`
}

type ListToolsResult struct {
	Tools []Tool `json:"tools"`
}

type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type Evidence struct {
	ID        string `json:"id,omitempty"`
	Kind      string `json:"kind"`
	Source    string `json:"source,omitempty"`
	Name      string `json:"name,omitempty"`
	MediaType string `json:"mediaType,omitempty"`
	SHA256    string `json:"sha256"`
	Trust     string `json:"trust,omitempty"`
}

type Confidence struct {
	Level string `json:"level"`
	Basis string `json:"basis"`
}

type ToolFailure struct {
	Code string `json:"code"`
}

type ToolOutput struct {
	SchemaVersion     string            `json:"schemaVersion"`
	Tool              string            `json:"tool"`
	Evidence          []Evidence        `json:"evidence"`
	Confidence        Confidence        `json:"confidence"`
	Unknowns          []string          `json:"unknowns"`
	Hashes            map[string]string `json:"hashes"`
	VerificationState string            `json:"verificationState"`
	Data              any               `json:"data,omitempty"`
	Error             *ToolFailure      `json:"error,omitempty"`
}

type CallToolResult struct {
	Content           []ContentBlock `json:"content"`
	StructuredContent ToolOutput     `json:"structuredContent"`
	IsError           bool           `json:"isError"`
}
