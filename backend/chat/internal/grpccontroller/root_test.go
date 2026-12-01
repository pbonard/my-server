package grpccontroller

import (
	"backend/chat/internal/controller"
	"backend/chat/internal/dto"
	"backend/common/proto"
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	memberId = uuid.New()
	otherId  = uuid.New()
	roomId   = uuid.New()
	errDB    = errors.New("cassandra down")
)

func newGRPCController(t *testing.T) (*GRPCController, *MockService) {
	svc := NewMockService(t)
	return NewGRPCController(controller.NewController(svc, http.NewServeMux()), svc), svc
}

func TestGRPCController_receiversWithoutConnectionAreReturnedForPush(t *testing.T) {
	gc, _ := newGRPCController(t)
	msgId := uuid.New()

	res, err := gc.RelayMessaging(context.Background(), &proto.RelayMessagingRequest{
		Id: msgId[:], ToIds: [][]byte{otherId[:]}, RoomId: roomId[:], FromId: memberId[:], ContentType: "text", Contents: []string{"hi"},
	})

	assert.NoError(t, err)
	assert.Equal(t, [][]byte{otherId[:]}, res.PushToIds)
}

func TestGRPCController_relaySignalWithoutConnectedMembers(t *testing.T) {
	gc, _ := newGRPCController(t)

	res, err := gc.RelaySignal(context.Background(), &proto.RelaySignalRequest{
		FromId: memberId[:], ToIds: [][]byte{otherId[:]}, Signal: []byte(`{}`),
	})

	assert.NoError(t, err)
	// a message, grpc can't send a nil one back to signalrelay
	assert.NotNil(t, res)
}

func TestGRPCController_checkInvite(t *testing.T) {
	gc, svc := newGRPCController(t)

	t.Run("the facts of the pair", func(t *testing.T) {
		svc.EXPECT().CheckInvite(mock.Anything, memberId, otherId).
			Return(&dto.CheckInviteResponse{SenderHasChat: true}, nil).Once()

		res, err := gc.CheckInvite(context.Background(), &proto.CheckInviteRequest{FromId: memberId[:], ToId: otherId[:]})

		require.NoError(t, err)
		assert.False(t, res.Blocked)
		assert.True(t, res.SenderHasChat)
	})
	t.Run("an id that is not a uuid", func(t *testing.T) {
		_, err := gc.CheckInvite(context.Background(), &proto.CheckInviteRequest{FromId: []byte("short"), ToId: otherId[:]})

		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})
	t.Run("a failed lookup", func(t *testing.T) {
		svc.EXPECT().CheckInvite(mock.Anything, memberId, otherId).Return(nil, errDB).Once()

		_, err := gc.CheckInvite(context.Background(), &proto.CheckInviteRequest{FromId: memberId[:], ToId: otherId[:]})

		assert.Equal(t, codes.Internal, status.Code(err))
	})
}
