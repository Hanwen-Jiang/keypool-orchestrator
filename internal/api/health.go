package api

import "net/http"

func (server *Server) handleHealth(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "healthy"})
}

func (server *Server) handleReady(writer http.ResponseWriter, request *http.Request) {
	if server.database == nil || server.database.PingContext(request.Context()) != nil {
		writeError(writer, http.StatusServiceUnavailable, "not_ready")
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}
