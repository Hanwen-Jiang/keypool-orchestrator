'use strict';

const { once } = require('node:events');
const readline = require('node:readline');

const MAX_FRAME_BYTES = 4 * 1024 * 1024;

class LineCodec {
  constructor(input, output) {
    this.input = input;
    this.output = output;
    this.writeChain = Promise.resolve();
  }

  async *messages() {
    const lines = readline.createInterface({ input: this.input, crlfDelay: Infinity });
    for await (const line of lines) {
      if (!line) throw new Error('empty JSON-RPC frame');
      if (Buffer.byteLength(line, 'utf8') > MAX_FRAME_BYTES) {
        throw new Error(`JSON-RPC frame exceeds ${MAX_FRAME_BYTES} bytes`);
      }
      let message;
      try {
        message = JSON.parse(line);
      } catch (error) {
        throw new Error(`decode JSON-RPC frame: ${error.message}`);
      }
      if (!message || Array.isArray(message) || message.jsonrpc !== '2.0') {
        throw new Error(`unsupported jsonrpc version ${JSON.stringify(message && message.jsonrpc)}`);
      }
      yield message;
    }
  }

  write(message) {
    this.writeChain = this.writeChain.then(async () => {
      if (!message || message.jsonrpc !== '2.0') {
        throw new Error(`unsupported jsonrpc version ${JSON.stringify(message && message.jsonrpc)}`);
      }
      const frame = `${JSON.stringify(message)}\n`;
      if (Buffer.byteLength(frame, 'utf8') - 1 > MAX_FRAME_BYTES) {
        throw new Error(`JSON-RPC frame exceeds ${MAX_FRAME_BYTES} bytes`);
      }
      if (!this.output.write(frame)) await once(this.output, 'drain');
    });
    return this.writeChain;
  }
}

module.exports = { LineCodec, MAX_FRAME_BYTES };
