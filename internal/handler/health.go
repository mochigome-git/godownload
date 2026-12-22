package handler

// HealthResponse is the /health answer. Features lets the dashboard offer
// only what this version of the service can do.
type HealthResponse struct {
	Status   string   `json:"status"`
	Features []string `json:"features"`
}

func Health() HealthResponse {
	return HealthResponse{Status: "ok", Features: []string{"column_decimals", "thin"}}
}
