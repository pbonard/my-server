package common

import (
	"encoding/json"

	"github.com/google/uuid"
)

// CallSignal is a WebRTC signal of a call for members connected to another chat server, chat publishes it on
// "<profile>.conversation-signal" and signalrelay hands it to their chat servers
type CallSignal struct {
	FromId uuid.UUID       `json:"fromId"`
	ToIds  []uuid.UUID     `json:"toIds"`
	Signal json.RawMessage `json:"signal,omitempty"`
}

type ChatMessage struct {
	Id          uuid.UUID `json:"id"`
	FromId      uuid.UUID `json:"fromId"`
	ToIdType    string    `json:"toIdType"`
	ToId        uuid.UUID `json:"toId"`
	ContentType string    `json:"contentType"`
	Contents    []string  `json:"contents"`
	// true for a message no one is pushed about, like the ones of the holidayfriend web app. left out it's false, so
	// the messages from before it was added, and of every client that doesn't send it, push as they always did
	NoPush bool `json:"noPush,omitempty"`
}

type PreparedMessage struct {
	NotificationId uint8       `json:"notificationId,omitempty"`
	Id             uuid.UUID   `json:"id"`
	ToIds          []uuid.UUID `json:"toIds"`
	RoomId         uuid.UUID   `json:"roomId"`
	FromId         uuid.UUID   `json:"fromId"`
	ContentType    string      `json:"contentType"`
	Contents       []string    `json:"contents"`
	// the ChatMessage's, messagerelay doesn't hand an undelivered one to notification
	NoPush bool `json:"noPush,omitempty"`
}

// TaskTypeHeader is the kafka header that says what a record asks for, so a consumer picks its handler without
// reading the value. kept on the record by the retry job
const TaskTypeHeader = "taskType"

// AuthTaskBan is the taskType of an AuthEvent that bans a member: auth deletes their account and bans their phone number
const AuthTaskBan = "ban"

// the taskTypes of the AuthEvents that mail a member, one per mail: auth makes and stores the code a mail carries, then
// sends it
const (
	// a code of the password flow, verifying the email of a member
	AuthTaskSendEmailVerify = "send-email-verify"
	// a code of the no password flow, for a first authenticator
	AuthTaskSendEmailSignup = "send-email-signup"
	// a code of the no password flow, replacing a lost authenticator
	AuthTaskSendEmailReset = "send-email-reset"
	// tells the owner a new authenticator replaced the old one, carries no code
	AuthTaskSendEmailAuthenticatorChanged = "send-email-authenticator-changed"
)

// PrefixAuthTopic is the topic of the auth of the app on the keyspace, the PROFILE env of a service
func PrefixAuthTopic(keyspace string) string {
	return keyspace + ".auth"
}

type NotificationMessage struct {
	TokenMap map[string]uuid.UUID `json:"tokenMap"`
	Title    string               `json:"title,omitempty"`
	SubTitle string               `json:"subtitle"`
	Text     string               `json:"text"`
	ImageURL string               `json:"imageURL,omitempty"`
}

type NotificationScheduling struct {
	ScheduledTime int64          `json:"scheduledTime,omitempty"`
	PartitionId   uuid.UUID      `json:"partitionId"`
	KeyId         uuid.UUID      `json:"keyId"`
	Contents      map[int]string `json:"contents"`
	Type          string         `json:"type,omitempty"`
}

type NotificationScheduled struct {
	PartitionId    uuid.UUID                    `json:"partitionId"`
	PartitionType  string                       `json:"partitionType"`
	ScheduledTime  int64                        `json:"scheduledTime"`
	SharedContents map[int]string               `json:"sharedContents"`
	Notifications  map[uuid.UUID]map[int]string `json:"notifications"`
}

// RetryEvent is sent to "exponential-backoff-retry", the job re-sends Value to Topic with Key and Headers
// plus a "partitionId" header holding PartitionId. A follow-up failure only needs PartitionId and Reason,
// []byte fields are base64 in json to match byte[] of the job
type RetryEvent struct {
	PartitionId string            `json:"partitionId"` // "<group>:<topic>:<partition>:<offset>" of the first failed record
	Reason      string            `json:"reason"`
	Backoff     int64             `json:"backoff,omitempty"`
	Multiplier  int64             `json:"multiplier,omitempty"`
	Cap         int64             `json:"cap,omitempty"`
	MaxFailure  int               `json:"maxFailure,omitempty"`
	Topic       string            `json:"topic,omitempty"`
	Key         []byte            `json:"key,omitempty"`
	Headers     map[string][]byte `json:"headers,omitempty"` // original headers without "partitionId"
	Value       []byte            `json:"value,omitempty"`
}
