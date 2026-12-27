package hosted

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/luminyra/seal"
)

// SocketPair creates an anonymous channel to exactly one child. Protect the
// close-on-exec setup against concurrent launches (including on macOS).
func SocketPair() (parent, child *os.File, err error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, nil, err
	}
	for _, fd := range fds {
		syscall.CloseOnExec(fd)
	}
	// Let Close interrupt a broker read when a child failed to start.
	if err := syscall.SetNonblock(fds[0], true); err != nil {
		_ = syscall.Close(fds[0])
		_ = syscall.Close(fds[1])
		return nil, nil, err
	}
	return os.NewFile(uintptr(fds[0]), "ward-broker"), os.NewFile(uintptr(fds[1]), "ward-consumer"), nil
}

// ServeTokens grants no choice of identity to the child. Its only request
// is a single byte, answered with a short-lived token or an empty string.
// Neither Ward error details nor the key ever cross this channel.
func ServeTokens(ctx context.Context, parent *os.File, source seal.TokenSource) {
	defer parent.Close()
	enc := json.NewEncoder(parent)
	var request [1]byte
	for {
		if _, err := io.ReadFull(parent, request[:]); err != nil || request[0] != 1 {
			return
		}
		bounded, cancel := context.WithTimeout(ctx, 6*time.Second)
		token, err := source.Token(bounded)
		cancel()
		if err != nil {
			token = ""
		}
		if ctx.Err() != nil || enc.Encode(token) != nil {
			return
		}
	}
}

// Source reads only the inherited broker socket, never files in the workspace.
type Source struct {
	conn    net.Conn
	mu      sync.Mutex
	decoder *json.Decoder
}

func Tokens() (*Source, error) {
	return newSource(os.NewFile(3, "ward-consumer"))
}

func newSource(f *os.File) (*Source, error) {
	defer f.Close()
	conn, err := net.FileConn(f)
	if err != nil {
		return nil, errors.New("missing Ward token channel")
	}
	if _, ok := conn.(*net.UnixConn); !ok {
		conn.Close()
		return nil, errors.New("invalid Ward token channel")
	}
	return &Source{conn: conn, decoder: json.NewDecoder(conn)}, nil
}

func (s *Source) Close() error { return s.conn.Close() }

var errToken = errors.New("Ward machine token unavailable")

func (s *Source) Token(ctx context.Context) (string, error) {
	// One request in flight keeps cancellation and renewal unambiguous. Finish
	// consuming an outstanding frame before allowing the next caller to read.
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.conn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		return "", errToken
	}
	if _, err := s.conn.Write([]byte{1}); err != nil {
		s.Close()
		return "", errToken
	}
	var token string
	if s.decoder.Decode(&token) != nil {
		s.Close()
		return "", errToken
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if token == "" {
		return "", errToken
	}
	return token, nil
}
