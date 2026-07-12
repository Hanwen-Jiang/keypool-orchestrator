package attemptbroker

import "context"

const (
	MaxFrameBytes                   = 16 * 1024
	SocketRelativePath              = "broker/capability.sock"
	OperationMailOTPPoll            = "mail.otp.poll"
	PurposeGitHubSignup             = "github-signup"
	PurposeGitHubDeviceVerification = "github-device-verification"
)

type Request struct {
	IdentityRef string
	Purpose     string
}

type Handler func(context.Context, Request) ([]byte, error)

type SecretRegistrar interface {
	AddSecret([]byte)
}

type Failure struct {
	Category   string
	ReasonCode string
}

func NewFailure(category, reasonCode string) *Failure {
	return &Failure{Category: category, ReasonCode: reasonCode}
}

func (failure *Failure) Error() string {
	return "OTP provider failed"
}

type Response struct {
	SchemaVersion string         `json:"schemaVersion"`
	OK            bool           `json:"ok"`
	Code          string         `json:"code,omitempty"`
	Error         *ResponseError `json:"error,omitempty"`
}

type ResponseError struct {
	Category   string `json:"category"`
	ReasonCode string `json:"reasonCode"`
}

var failureCategories = map[string]string{
	"provider_timeout":       "transient_network",
	"provider_unavailable":   "transient_network",
	"stale_config":           "stale_remote_config",
	"invalid_request":        "invalid_config",
	"unsupported":            "unsupported_capability",
	"manual_action_required": "manual_required",
	"provider_failed":        "fatal",
}

func validFailure(category, reasonCode string) bool {
	return failureCategories[reasonCode] == category
}
