package pipeline

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

func TestCompatibilityOTPProviderRunsLiveIMAPAndPOP3ThroughRealStdioWorker(t *testing.T) {
	for _, protocol := range []string{"imap", "pop3"} {
		t.Run(protocol, func(t *testing.T) {
			now := time.Now().UTC()
			server := startLoopbackMailProtocolServer(t, protocol, now)
			t.Setenv("KEYPOOL_TEST_STDIO_MAIL_ADDRESS", "fixture.user@recipient.invalid")
			t.Setenv("KEYPOOL_TEST_STDIO_MAIL_AUTH", "FIXTURE_STDIO_MAIL_AUTH")

			repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
			if err != nil {
				t.Fatalf("resolve compatibility repository root: %v", err)
			}
			repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
			if err != nil {
				t.Fatalf("canonicalize compatibility repository root: %v", err)
			}
			process := workers.ProcessSpec{
				Command:   filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
				Directory: repositoryRoot,
				Env: []string{
					"KEYPOOL_APP_ROOT=" + repositoryRoot,
					"KEYPOOL_ENABLE_LIVE_WORKERS=1",
				},
			}
			supervisor := workers.NewSupervisor(workers.SupervisorOptions{
				Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
			})
			var lastResult contracts.JobResult
			provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
				Process: process, Claims: &compatibilityClaimReader{}, Now: time.Now,
				Dispatch: func(ctx context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
					result, dispatchErr := supervisor.Dispatch(ctx, input, nil)
					lastResult = result
					return result, dispatchErr
				},
			})
			if err != nil {
				t.Fatalf("create real %s compatibility provider: %v", protocol, err)
			}
			runDirectory := otpRunDirectory(t)
			prepare := compatibilityPrepareInput(
				time.Now().UTC(), runDirectory,
				compatibilityLoopbackSocketProfileJSON(t, protocol, server.host, server.port),
			)
			prepare.AddressSecretReference = secrets.Reference{
				Scheme: secrets.SchemeEnv, Locator: "KEYPOOL_TEST_STDIO_MAIL_ADDRESS",
			}

			prepared, err := provider.Prepare(context.Background(), prepare)
			if err != nil {
				t.Fatalf(
					"prepare real %s compatibility provider: %v connections=%d status=%q worker_error=%#v",
					protocol, err, server.connections.Load(), lastResult.Status, lastResult.Error,
				)
			}
			claim, err := provider.PollAndClaim(context.Background(), OTPPollInput{
				IdentityRef: prepare.IdentityRef, Purpose: prepare.Purpose,
				Deadline: prepare.Deadline, Snapshot: prepared.Snapshot,
			})
			if err != nil {
				t.Fatalf(
					"poll real %s compatibility provider: %v connections=%d status=%q worker_error=%#v",
					protocol, err, server.connections.Load(), lastResult.Status, lastResult.Error,
				)
			}
			resolved, err := secrets.NewResolver(secrets.ResolverOptions{}).Resolve(
				context.Background(), claim.SecretReference,
			)
			if err != nil {
				t.Fatalf("resolve real %s compatibility OTP: %v", protocol, err)
			}
			defer secrets.Wipe(resolved)
			if string(resolved) != "F1X2T3\n" || server.connections.Load() != 2 ||
				len(prepared.ResourceUpdates) != 1 || len(claim.ResourceUpdates) != 1 {
				t.Fatalf(
					"real %s compatibility result connections=%d prepared=%#v claim=%#v",
					protocol, server.connections.Load(), prepared, claim,
				)
			}
			info, err := os.Stat(claim.SecretReference.Locator)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("real %s OTP artifact info=%v error=%v", protocol, info, err)
			}
		})
	}
}

func compatibilityLoopbackSocketProfileJSON(
	t *testing.T,
	protocol string,
	host string,
	port int,
) string {
	t.Helper()
	message := map[string]any{
		"source": protocol, "auth_ref": "env://KEYPOOL_TEST_STDIO_MAIL_AUTH",
	}
	connector := "mail-message-" + protocol
	switch protocol {
	case "imap":
		message["imap"] = map[string]any{
			"host": host, "port": port, "tls_mode": "plain", "folder": "INBOX",
			"timeout_ms": 2000, "max_messages": 20, "max_message_bytes": 65536,
		}
	case "pop3":
		message["pop3"] = map[string]any{
			"host": host, "port": port, "tls_mode": "plain",
			"timeout_ms": 2000, "max_messages": 20, "max_message_bytes": 65536,
		}
	default:
		t.Fatalf("unsupported loopback mail protocol %q", protocol)
	}
	return compatibilityProfileWithMessage(t, connector, message)
}

type loopbackMailProtocolServer struct {
	listener    net.Listener
	protocol    string
	now         time.Time
	host        string
	port        int
	connections atomic.Int32
	done        chan struct{}
	failure     chan error
}

func startLoopbackMailProtocolServer(
	t *testing.T,
	protocol string,
	now time.Time,
) *loopbackMailProtocolServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for loopback %s server: %v", protocol, err)
	}
	host, rawPort, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		_ = listener.Close()
		t.Fatalf("split loopback %s address: %v", protocol, err)
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil {
		_ = listener.Close()
		t.Fatalf("parse loopback %s port: %v", protocol, err)
	}
	server := &loopbackMailProtocolServer{
		listener: listener, protocol: protocol, now: now, host: host, port: port,
		done: make(chan struct{}), failure: make(chan error, 1),
	}
	go server.serve()
	t.Cleanup(func() {
		_ = server.listener.Close()
		<-server.done
		select {
		case serveErr := <-server.failure:
			t.Errorf("loopback %s server: %v", protocol, serveErr)
		default:
		}
	})
	return server
}

func (server *loopbackMailProtocolServer) serve() {
	defer close(server.done)
	for {
		connection, err := server.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			server.fail(err)
			return
		}
		call := server.connections.Add(1)
		_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
		switch server.protocol {
		case "imap":
			err = serveLoopbackIMAP(connection, call, server.now)
		case "pop3":
			err = serveLoopbackPOP3(connection, call, server.now)
		default:
			err = fmt.Errorf("unsupported loopback mail protocol")
		}
		_ = connection.Close()
		if err != nil {
			server.fail(err)
			_ = server.listener.Close()
			return
		}
	}
}

func (server *loopbackMailProtocolServer) fail(err error) {
	select {
	case server.failure <- err:
	default:
	}
}

type loopbackMailMessage struct {
	id      string
	content []byte
}

func loopbackMessages(call int32, now time.Time, imap bool) []loopbackMailMessage {
	beforeID := "uid-before"
	liveID := "uid-live"
	if imap {
		beforeID = "101"
		liveID = "102"
	}
	messages := []loopbackMailMessage{{
		id: beforeID,
		content: loopbackRFC822Message(
			now.Add(-time.Minute), "Your verification code is: O1L2D3",
		),
	}}
	if call > 1 {
		messages = append(messages, loopbackMailMessage{
			id: liveID,
			content: loopbackRFC822Message(
				now.Add(time.Second), "Your verification code is: F1X2T3",
			),
		})
	}
	return messages
}

func loopbackRFC822Message(receivedAt time.Time, body string) []byte {
	return []byte(strings.Join([]string{
		"From: GitHub <noreply@github.com>",
		"To: fixture.user@recipient.invalid",
		"Subject: GitHub verification",
		"Date: " + receivedAt.Format(time.RFC1123Z),
		"Content-Type: text/plain; charset=utf-8",
		"",
		body,
		"",
	}, "\r\n"))
}

func serveLoopbackIMAP(connection net.Conn, call int32, now time.Time) error {
	reader := bufio.NewReader(connection)
	writer := bufio.NewWriter(connection)
	if err := writeAndFlush(writer, "* OK fixture IMAP ready\r\n"); err != nil {
		return err
	}
	messages := loopbackMessages(call, now, true)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("read IMAP command: %w", err)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		parts := strings.SplitN(line, " ", 2)
		if len(parts) != 2 || parts[0] == "" {
			return fmt.Errorf("invalid IMAP command")
		}
		tag := parts[0]
		command := strings.ToUpper(parts[1])
		switch {
		case command == "CAPABILITY":
			err = writeAndFlush(writer,
				"* CAPABILITY IMAP4REV1\r\n"+tag+" OK CAPABILITY completed\r\n",
			)
		case strings.HasPrefix(command, "LOGIN "):
			if !strings.Contains(command, "FIXTURE.USER@RECIPIENT.INVALID") ||
				!strings.Contains(command, "FIXTURE_STDIO_MAIL_AUTH") {
				return fmt.Errorf("IMAP login binding is invalid")
			}
			err = writeAndFlush(writer, tag+" OK LOGIN completed\r\n")
		case strings.HasPrefix(command, "EXAMINE "):
			err = writeAndFlush(writer, fmt.Sprintf(
				"* %d EXISTS\r\n%s OK [READ-ONLY] EXAMINE completed\r\n", len(messages), tag,
			))
		case command == "UID SEARCH ALL":
			ids := make([]string, len(messages))
			for index, message := range messages {
				ids[index] = message.id
			}
			err = writeAndFlush(writer,
				"* SEARCH "+strings.Join(ids, " ")+"\r\n"+tag+" OK SEARCH completed\r\n",
			)
		case strings.HasPrefix(command, "UID FETCH "):
			fields := strings.Fields(parts[1])
			if len(fields) < 3 {
				return fmt.Errorf("invalid IMAP UID FETCH command")
			}
			message, sequence, ok := loopbackMessageByID(messages, fields[2])
			if !ok {
				return fmt.Errorf("unknown IMAP UID")
			}
			if _, err = fmt.Fprintf(
				writer, "* %d FETCH (UID %s BODY[] {%d}\r\n", sequence, message.id, len(message.content),
			); err == nil {
				_, err = writer.Write(message.content)
			}
			if err == nil {
				_, err = fmt.Fprintf(writer, ")\r\n%s OK UID FETCH completed\r\n", tag)
			}
			if err == nil {
				err = writer.Flush()
			}
		case command == "LOGOUT":
			if err := writeAndFlush(writer,
				"* BYE fixture IMAP closing\r\n"+tag+" OK LOGOUT completed\r\n",
			); err != nil {
				return err
			}
			return nil
		default:
			return fmt.Errorf("unsupported IMAP command")
		}
		if err != nil {
			return err
		}
	}
}

func loopbackMessageByID(
	messages []loopbackMailMessage,
	id string,
) (loopbackMailMessage, int, bool) {
	for index, message := range messages {
		if message.id == id {
			return message, index + 1, true
		}
	}
	return loopbackMailMessage{}, 0, false
}

func serveLoopbackPOP3(connection net.Conn, call int32, now time.Time) error {
	reader := bufio.NewReader(connection)
	writer := bufio.NewWriter(connection)
	if err := writeAndFlush(writer, "+OK fixture POP3 ready\r\n"); err != nil {
		return err
	}
	messages := loopbackMessages(call, now, false)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("read POP3 command: %w", err)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		upper := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(upper, "USER "):
			if !strings.Contains(upper, "FIXTURE.USER@RECIPIENT.INVALID") {
				return fmt.Errorf("POP3 user binding is invalid")
			}
			err = writeAndFlush(writer, "+OK user accepted\r\n")
		case strings.HasPrefix(upper, "PASS "):
			if !strings.Contains(upper, "FIXTURE_STDIO_MAIL_AUTH") {
				return fmt.Errorf("POP3 auth binding is invalid")
			}
			err = writeAndFlush(writer, "+OK auth accepted\r\n")
		case upper == "UIDL":
			var response strings.Builder
			response.WriteString("+OK UIDL follows\r\n")
			for index, message := range messages {
				fmt.Fprintf(&response, "%d %s\r\n", index+1, message.id)
			}
			response.WriteString(".\r\n")
			err = writeAndFlush(writer, response.String())
		case strings.HasPrefix(upper, "RETR "):
			index, parseErr := strconv.Atoi(strings.TrimSpace(line[len("RETR "):]))
			if parseErr != nil || index < 1 || index > len(messages) {
				return fmt.Errorf("invalid POP3 RETR index")
			}
			var response strings.Builder
			response.WriteString("+OK message follows\r\n")
			for _, messageLine := range strings.Split(
				strings.TrimSuffix(string(messages[index-1].content), "\r\n"), "\r\n",
			) {
				if strings.HasPrefix(messageLine, ".") {
					response.WriteByte('.')
				}
				response.WriteString(messageLine)
				response.WriteString("\r\n")
			}
			response.WriteString(".\r\n")
			err = writeAndFlush(writer, response.String())
		case upper == "QUIT":
			if err := writeAndFlush(writer, "+OK fixture POP3 closing\r\n"); err != nil {
				return err
			}
			return nil
		default:
			return fmt.Errorf("unsupported POP3 command")
		}
		if err != nil {
			return err
		}
	}
}

func writeAndFlush(writer *bufio.Writer, value string) error {
	if _, err := writer.WriteString(value); err != nil {
		return err
	}
	return writer.Flush()
}
