package workers

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

const MaxFrameBytes = 4 << 20

type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type Message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type Codec struct {
	reader *bufio.Reader
	writer io.Writer
	mu     sync.Mutex
}

func NewCodec(reader io.Reader, writer io.Writer) *Codec {
	codec := &Codec{writer: writer}
	if reader != nil {
		codec.reader = bufio.NewReaderSize(reader, MaxFrameBytes+2)
	}
	return codec
}

func (c *Codec) Read() (Message, error) {
	if c.reader == nil {
		return Message{}, errors.New("JSON-RPC codec has no reader")
	}

	line, err := c.reader.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return Message{}, fmt.Errorf("JSON-RPC frame exceeds %d bytes", MaxFrameBytes)
	}
	if errors.Is(err, io.EOF) {
		if len(line) == 0 {
			return Message{}, io.EOF
		}
		return Message{}, errors.New("unterminated JSON-RPC frame")
	}
	if err != nil {
		return Message{}, fmt.Errorf("read JSON-RPC frame: %w", err)
	}

	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) > MaxFrameBytes {
		return Message{}, fmt.Errorf("JSON-RPC frame exceeds %d bytes", MaxFrameBytes)
	}
	if len(line) == 0 {
		return Message{}, errors.New("empty JSON-RPC frame")
	}

	var message Message
	if err := json.Unmarshal(line, &message); err != nil {
		return Message{}, fmt.Errorf("decode JSON-RPC frame: %w", err)
	}
	if message.JSONRPC != "2.0" {
		return Message{}, fmt.Errorf("unsupported jsonrpc version %q", message.JSONRPC)
	}
	return message, nil
}

func (c *Codec) Write(message Message) error {
	if c.writer == nil {
		return errors.New("JSON-RPC codec has no writer")
	}
	if message.JSONRPC != "2.0" {
		return fmt.Errorf("unsupported jsonrpc version %q", message.JSONRPC)
	}

	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode JSON-RPC frame: %w", err)
	}
	if len(data) > MaxFrameBytes {
		return fmt.Errorf("JSON-RPC frame exceeds %d bytes", MaxFrameBytes)
	}
	data = append(data, '\n')

	c.mu.Lock()
	defer c.mu.Unlock()
	for len(data) > 0 {
		n, writeErr := c.writer.Write(data)
		if writeErr != nil {
			return fmt.Errorf("write JSON-RPC frame: %w", writeErr)
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
