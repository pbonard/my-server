package constant

const RoleUser = "user"

const (
	AuthIdTTL       = 500
	OtpTTL          = 300
	AccessTokenTTL  = 600
	RefreshTokenTTL = 15552000
	NonceTTL        = 604800
	// a login code can be requested once per this many seconds for an email
	NoPasswordEmailOTPCooldownTTL = 60
	// wrong guesses of an emailed code before it stops working
	EmailOTPMaxAttempts = 5
	// time to scan the QR code and enter its first code
	TOTPSetupTTL = 900
	// wrong guesses of an authenticator code per window, then it is locked until the window ends
	TOTPMaxAttempts = 5
	TOTPAttemptTTL  = 300
)

// what an email is for: the purpose of a send-email AuthEvent, stored with the code it carries and then with the
// authenticator setup that code hands out. a setup made from a signup code can't replace a working authenticator
const (
	// a code of the password flow, verifies the email of the member stored with it
	EmailPurposeVerify = "verify"
	// a code of the no password flow, turns on a first authenticator
	EmailPurposeSignup = "signup"
	// a code of the no password flow, replaces a lost authenticator
	EmailPurposeReset = "reset"
	// tells the owner a new authenticator replaced the old one, carries no code
	EmailPurposeAuthenticatorChanged = "authenticator-changed"
)

const (
	AppleKeyUrl    = "https://appleid.apple.com/auth/keys"
	AppleIssuerUrl = "https://appleid.apple.com"
)
