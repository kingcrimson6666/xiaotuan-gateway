package relay

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"personal-agent/platform/internal/access"
)

// Only an acknowledged product-side Android revocation may retire a mobile
// identity. Existing desktop builds submit security/controls without a second
// gateway call. The target is scoped to the authenticated account by Directory.
var mobileDevice = regexp.MustCompile("^android-[0-9a-f]{12}$")

func (s *Service) finishMobileRevocation(ctx context.Context, actor access.Person, request, response []byte) error {
	var command struct {
		Action    string `json:"action"`
		Target    string `json:"target_id"`
		Operation string `json:"operation_id"`
	}
	var receipt struct {
		Action      string `json:"action"`
		Invalidated *int   `json:"invalidated"`
	}
	if json.Unmarshal(request, &command) != nil || command.Action != "revoke_device" ||
		!mobileDevice.MatchString(command.Target) || command.Target == actor.Device || command.Operation == "" {
		return nil
	}
	if json.Unmarshal(response, &receipt) != nil || receipt.Action != command.Action ||
		receipt.Invalidated == nil || *receipt.Invalidated < 0 {
		return errors.New("unconfirmed mobile revocation")
	}
	// Replays and Android callers that disable the gateway first may find
	// the device already inactive. Do not increment its epoch again.
	timeout, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := s.Directory.Revoke(timeout, actor, command.Target); err != nil && !errors.Is(err, access.ErrConflict) {
		return err
	}
	s.disconnect(actor.Account, command.Target)
	return nil
}
