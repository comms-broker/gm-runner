package other

import "go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"

func Status() gmproto.MessageStatusType { return gmproto.MessageStatusType_INCOMING_COMPLETE }
