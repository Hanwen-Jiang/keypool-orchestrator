package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

func (server *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		authorization := request.Header.Get("Authorization")
		scheme, value, found := strings.Cut(authorization, " ")
		candidateHash := sha256.Sum256([]byte(value))
		valid := found &&
			scheme == "Bearer" &&
			value != "" &&
			subtle.ConstantTimeCompare(candidateHash[:], server.tokenHash[:]) == 1
		if !valid {
			writer.Header().Set("WWW-Authenticate", `Bearer realm="keypool"`)
			writeError(writer, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(writer, request)
	})
}
