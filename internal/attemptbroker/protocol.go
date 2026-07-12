package attemptbroker

import "context"

const (
	MaxFrameBytes                   = 16 * 1024
	MaxChallengeURLBytes            = 2048
	MaxChallengeSiteKeyBytes        = 1024
	MaxChallengeMetadataEntries     = 16
	MaxChallengeMetadataKeyBytes    = 64
	MaxChallengeMetadataValueBytes  = 2048
	MaxChallengeMetadataBytes       = 8 * 1024
	MaxChallengeSecretBytes         = 8 * 1024
	MaxChallengeFields              = 16
	MaxChallengeFieldNameBytes      = 64
	MaxChallengeFieldValueBytes     = 4096
	MaxChallengeCoordinates         = 32
	MaxChallengeDimension           = 10_000
	SocketRelativePath              = "broker/capability.sock"
	OperationMailOTPPoll            = "mail.otp.poll"
	OperationChallengeSolve         = "challenge.solve"
	PurposeGitHubSignup             = "github-signup"
	PurposeGitHubDeviceVerification = "github-device-verification"
	ChallengeTurnstile              = "turnstile"
	ChallengeHCaptcha               = "hcaptcha"
	ChallengeFunCaptcha             = "funcaptcha"
	ChallengeTencent                = "tencent"
	ChallengeGoCaptchaCoordinates   = "gocaptcha-coordinates"
	ChallengeSlide                  = "slide"
	SolutionToken                   = "token"
	SolutionFields                  = "fields"
	SolutionCoordinates             = "coordinates"
)

type Request struct {
	IdentityRef string
	Purpose     string
}

type Handler func(context.Context, Request) ([]byte, error)

type Challenge struct {
	SchemaVersion string
	Type          string
	WebsiteURL    string
	SiteKey       string
	Metadata      map[string]string
	Bounds        *CoordinateBounds
}

type CoordinateBounds struct {
	Width  int `json:"width"`
	Height int `json:"height"`
}

type Coordinate struct {
	X int `json:"x"`
	Y int `json:"y"`
}

type ChallengeRequest struct {
	IdentityRef string
	Purpose     string
	Challenge   Challenge
}

type ChallengeField struct {
	Name  string
	Value []byte
}

type ChallengeSolution struct {
	Kind        string
	Token       []byte
	Fields      []ChallengeField
	Coordinates []Coordinate
}

type ChallengeHandler func(context.Context, ChallengeRequest) (ChallengeSolution, error)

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
	return "attempt capability provider failed"
}

type Response struct {
	SchemaVersion string                     `json:"schemaVersion"`
	OK            bool                       `json:"ok"`
	Code          string                     `json:"code,omitempty"`
	Solution      *ChallengeSolutionResponse `json:"solution,omitempty"`
	Error         *ResponseError             `json:"error,omitempty"`
}

type ChallengeSolutionResponse struct {
	Kind        string            `json:"kind"`
	Token       string            `json:"token,omitempty"`
	Fields      map[string]string `json:"fields,omitempty"`
	Coordinates []Coordinate      `json:"coordinates,omitempty"`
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
